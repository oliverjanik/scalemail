package sender

import (
	"bufio"
	"net"
	"net/smtp"
	"strings"
	"testing"

	"scalemail/emailq"
)

// fakeMX is a minimal SMTP server that holds transaction state the way Microsoft 365 does: a
// second MAIL FROM without RSET is refused with 503.
type fakeMX struct {
	rejectRcpt   string // RCPT TO answered 550
	deferRcpt    string // RCPT TO answered 452, as Microsoft 365 throttles a new IP
	dropOnRcpt   string // RCPT TO that makes the server hang up
	rejectBodyOf string // sender whose message is refused after the body

	delivered chan []string // gets the accepted recipients of each body, if set
}

func (f fakeMX) serve(conn net.Conn) {
	defer conn.Close()

	r := bufio.NewReader(conn)
	reply := func(s string) { conn.Write([]byte(s + "\r\n")) }

	reply("220 fake ESMTP")

	inTxn := false
	from := ""
	var rcpts []string

	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}

		cmd := strings.TrimSpace(line)
		upper := strings.ToUpper(cmd)

		switch {
		case strings.HasPrefix(upper, "EHLO"), strings.HasPrefix(upper, "HELO"):
			reply("250 fake")
		case strings.HasPrefix(upper, "MAIL FROM:"):
			if inTxn {
				reply("503 5.5.2 Sender already specified")
				continue
			}
			inTxn = true
			from = cmd
			rcpts = nil
			reply("250 2.1.0 Sender OK")
		case strings.HasPrefix(upper, "RCPT TO:"):
			if f.dropOnRcpt != "" && strings.Contains(cmd, f.dropOnRcpt) {
				return
			}
			if f.rejectRcpt != "" && strings.Contains(cmd, f.rejectRcpt) {
				reply("550 5.1.1 Recipient address rejected")
				continue
			}
			if f.deferRcpt != "" && strings.Contains(cmd, f.deferRcpt) {
				reply("452 4.5.3 Too many recipients")
				continue
			}
			rcpts = append(rcpts, cmd[len("RCPT TO:"):])
			reply("250 2.1.5 Recipient OK")
		case upper == "DATA":
			reply("354 Start mail input")
			for {
				l, err := r.ReadString('\n')
				if err != nil {
					return
				}
				if l == ".\r\n" {
					break
				}
			}
			inTxn = false
			if f.rejectBodyOf != "" && strings.Contains(from, f.rejectBodyOf) {
				reply("554 5.7.1 Message rejected")
				continue
			}
			if f.delivered != nil {
				f.delivered <- rcpts
			}
			reply("250 2.6.0 Queued")
		case upper == "RSET":
			inTxn = false
			reply("250 2.0.0 Reset")
		case upper == "QUIT":
			reply("221 2.0.0 Bye")
			return
		default:
			reply("500 5.5.1 Unknown command")
		}
	}
}

func dialFake(t *testing.T, f fakeMX) *Connection {
	t.Helper()

	client, server := net.Pipe()
	go f.serve(server)

	c, err := smtp.NewClient(client, "fake")
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	conn := NewConnection("test.local")
	conn.c = c

	if err := conn.Hello(); err != nil {
		t.Fatalf("Hello: %v", err)
	}

	t.Cleanup(conn.Close)

	return conn
}

func msg(from string, to ...string) *emailq.Msg {
	return &emailq.Msg{
		From: from,
		To:   to,
		Data: []byte("Subject: test\r\n\r\nbody\r\n"),
	}
}

// The bug behind devops-infrastructure#650: one rejected recipient made every later message in
// the batch fail with 503, on every retry.
func TestRejectedRecipientDoesNotPoisonTheSession(t *testing.T) {
	c := dialFake(t, fakeMX{rejectRcpt: "gone@example.org"})

	refused := c.Send(msg("no-reply@unifii.test", "gone@example.org"))
	if len(refused) != 1 || !refused[0].Permanent {
		t.Fatalf("expected gone@ refused for good, got %v", refused)
	}

	if !c.Usable() {
		t.Fatal("session should stay usable after a rejected recipient")
	}

	if refused := c.Send(msg("no-reply@unifii.test", "ok@example.org")); refused != nil {
		t.Fatalf("next message on the same session failed: %v", refused)
	}
}

// The smtp2 dead letters of 15 December: Microsoft 365 took the first recipient and answered 452
// for the second, and the whole message was retried until it was given up.
func TestRefusedRecipientsDoNotStopTheOthers(t *testing.T) {
	delivered := make(chan []string, 1)
	c := dialFake(t, fakeMX{deferRcpt: "later@example.org", rejectRcpt: "gone@example.org", delivered: delivered})

	refused := c.Send(msg("no-reply@unifii.test", "ok@example.org", "later@example.org", "gone@example.org"))

	select {
	case got := <-delivered:
		if len(got) != 1 || !strings.Contains(got[0], "ok@example.org") {
			t.Fatalf("body went to %v, want ok@ only", got)
		}
	default:
		t.Fatal("the body was never sent")
	}

	if len(refused) != 2 || refused[0].Addr != "later@example.org" || refused[0].Permanent ||
		refused[1].Addr != "gone@example.org" || !refused[1].Permanent {
		t.Fatalf("want later@ deferred and gone@ rejected, got %v", refused)
	}
}

// A body refused for good is final for the recipients that were sent it, not for one deferred earlier.
func TestRejectedBodyKeepsEarlierDeferrals(t *testing.T) {
	c := dialFake(t, fakeMX{deferRcpt: "later@example.org", rejectBodyOf: "spammy@unifii.test"})

	refused := c.Send(msg("spammy@unifii.test", "ok@example.org", "later@example.org"))

	if len(refused) != 2 || refused[0].Addr != "later@example.org" || refused[0].Permanent ||
		refused[1].Addr != "ok@example.org" || !refused[1].Permanent {
		t.Fatalf("want later@ deferred and ok@ rejected, got %v", refused)
	}

	if !c.Usable() {
		t.Fatal("session should stay usable after the server refuses a body")
	}

	if refused := c.Send(msg("no-reply@unifii.test", "ok@example.org")); refused != nil {
		t.Fatalf("next message on the same session failed: %v", refused)
	}
}

func TestDroppedConnectionMarksTheSessionUnusable(t *testing.T) {
	c := dialFake(t, fakeMX{dropOnRcpt: "hangup@example.org"})

	if refused := c.Send(msg("no-reply@unifii.test", "ok@example.org", "hangup@example.org")); len(refused) != 2 || refused[0].Permanent {
		t.Fatalf("expected both recipients kept for a retry, got %v", refused)
	}

	if c.Usable() {
		t.Fatal("session should be unusable after the server hangs up")
	}
}
