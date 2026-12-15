package sender

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/smtp"
	"net/textproto"
	"strings"

	"scalemail/emailq"
)

type Connection struct {
	addr string
	c    *smtp.Client

	// broken marks a session that cannot carry another message: the connection failed, or a
	// send failed mid-body. It stays set until the next Open.
	broken bool

	hello string

	signers Signers
}

func NewConnection(hello string, options ...func(*Connection)) *Connection {
	c := &Connection{hello: hello}

	for _, opt := range options {
		opt(c)
	}

	return c
}

func WithDKIM(signers Signers) func(*Connection) {
	return func(c *Connection) {
		c.signers = signers
	}
}

// Opens an SMTP connection to given host
func (c *Connection) Open(host string) error {
	// find target server, e.g. gmail
	mda, err := findMDA(host)
	if err != nil {
		return fmt.Errorf("failed to look up MX record for %v: %v", host, err)
	}

	// remove trailing dot from the MX record
	addr := strings.TrimSuffix(mda, ".")

	c.c, err = smtp.Dial(addr + ":25") // add port
	if err != nil {
		return fmt.Errorf("failed to dial %v: %v", host, err)
	}

	c.broken = false

	if c == nil { // no connection let's short circuit
		return fmt.Errorf("connection not made to %v", host)
	}

	return nil
}

// Initialises the conversation with the remote server and negotiates encryption
// This call has to appear before sending any emails
func (c *Connection) Hello() error {
	// start the conversation
	if err := c.c.Hello(c.hello); err != nil {
		return err
	}

	// attempt TLS
	if ok, _ := c.c.Extension("STARTTLS"); ok {
		config := &tls.Config{
			ServerName:         c.addr,
			InsecureSkipVerify: true,
		}
		if err := c.c.StartTLS(config); err != nil {
			return err
		}
	}

	return nil
}

// Refusal is a recipient the server turned down at RCPT TO, with its reply.
type Refusal struct {
	Addr string
	Err  error
}

// Send delivers one message to the recipients the server accepts and returns the ones it refused.
// An error means the message failed for every recipient. Either way the session is left ready for
// the next message (RSET after a rejected command) or marked unusable; see Usable.
func (c *Connection) Send(msg *emailq.Msg) ([]Refusal, error) {
	if err := c.c.Mail(msg.From); err != nil {
		return nil, c.abort(err)
	}

	// A refused recipient does not stop the others: Microsoft 365 answers 452 for every recipient
	// after the first while it throttles a sending IP (RFC 5321 3.3: send those later).
	var refused []Refusal
	for _, addr := range msg.To {
		if err := c.c.Rcpt(addr); err != nil {
			if !isReply(err) {
				return nil, c.abort(err)
			}

			refused = append(refused, Refusal{addr, err})
		}
	}

	if len(refused) == len(msg.To) {
		c.reset()
		return refused, nil
	}

	w, err := c.c.Data()
	if err != nil {
		return nil, c.abort(err)
	}

	// From here the server is reading the body: a failure leaves the session mid-DATA, where an
	// RSET would be read as body text, so the session is given up.
	// if the sender domain has no key or signing fails, send the message without signature
	signer := c.signers.For(msg.From)
	if signer == nil || signer.Sign(msg.Data, w) != nil {
		if _, err = w.Write(msg.Data); err != nil {
			c.broken = true
			return nil, err
		}
	}

	// Close ends the body and reads the server's verdict. A rejection there ends the
	// transaction and leaves the session usable; anything else does not.
	if err = w.Close(); err != nil {
		if !isReply(err) {
			c.broken = true
		}
		return nil, err
	}

	return refused, nil
}

// abort ends a transaction the server refused part-way, so that the next MAIL FROM is not
// answered "503 Sender already specified". A connection that failed is given up instead.
func (c *Connection) abort(err error) error {
	if isReply(err) {
		c.reset()
	} else {
		c.broken = true
	}

	return err
}

func (c *Connection) reset() {
	if c.c.Reset() != nil {
		c.broken = true
	}
}

// Permanent reports whether err is a 5xx reply: sending the same thing again will not help.
func Permanent(err error) bool {
	var reply *textproto.Error
	return errors.As(err, &reply) && reply.Code >= 500
}

// Usable reports whether the session can carry another message.
func (c *Connection) Usable() bool {
	return c.c != nil && !c.broken
}

// Close drops the connection without QUIT, for a session that is no longer usable.
func (c *Connection) Close() {
	if c.c != nil {
		c.c.Close()
		c.c = nil
	}
}

// isReply reports whether err is an SMTP reply from the server, as opposed to a failed connection.
func isReply(err error) bool {
	var reply *textproto.Error
	return errors.As(err, &reply)
}

// Finalises and closes the connection
func (c *Connection) Quit() error {
	return c.c.Quit()
}

// Find Mail Delivery Agent based on DNS MX record
func findMDA(host string) (string, error) {
	results, err := net.LookupMX(host)
	if err != nil {
		return "", err
	}

	if len(results) == 0 {
		return "", errors.New("no MX records found")
	}

	// todo: support for multiple MX records
	return results[0].Host, nil
}
