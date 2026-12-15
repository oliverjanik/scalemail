package main

import (
	"crypto"
	"crypto/x509"
	"encoding/pem"
	"flag"
	"fmt"
	"io/ioutil"
	"log"
	"runtime/debug"
	"strings"
	"time"

	"scalemail/daemon"
	"scalemail/emailq"
	"scalemail/sender"
)

const (
	version    = "0.13"
	maxRetries = 6
)

var (
	q         *emailq.EmailQ
	localname string
	signers   = sender.Signers{}
	signal    chan struct{}
)

func main() {
	flag.StringVar(&localname, "localname", "localhost", "What server sends out as helo greeting")
	flag.Func("dkim", "DKIM signing key as domain:selector:keyfile, repeat for each sending domain", addDKIM)
	flag.Parse()

	log.Println("Localname:", localname)

	// open up persistent queue
	var err error
	q, err = emailq.New("emails.db")
	if err != nil {
		log.Panic(err)
	}
	defer q.Close()

	// signals new message just arrived
	signal = make(chan struct{}, 1)

	// wakes up sending goroutine every minute to check queue and run scheduled messages
	t := time.NewTicker(time.Duration(1) * time.Minute)

	// kick off the sending loop
	go sendLoop(t.C)

	daemon.HandleFunc(handle)

	log.Println("Version:", version)
	log.Println("Listening on :587")

	// kick off listener for incoming connections
	err = daemon.ListenAndServe(":587")
	if err != nil {
		log.Println("Could not launch daeamon:", err)
	}

	t.Stop()
}

func handle(msg *daemon.Msg) {
	for _, m := range split(msg) {
		err := q.Push(m)
		if err != nil {
			log.Print(err)
			continue
		}
		log.Println("Pushing incoming email", msg.To, ". Queue length", q.Length())
	}

	wake()
}

// wake makes the sender check the queue now rather than at the next tick.
func wake() {
	select {
	case signal <- struct{}{}:
	default:
	}
}

// splits messages by host, incoming email to 3 different domains becomes 3 messages
func split(msg *daemon.Msg) (messages []*emailq.Msg) {
	hostMap := make(map[string][]string)

	seen := make(map[string]bool)

	for _, to := range msg.To {
		// a repeated address would be sent the message twice, or both sent and retried
		if seen[to] {
			continue
		}
		seen[to] = true

		host := strings.Split(to, "@")[1]
		hostMap[host] = append(hostMap[host], to)
	}

	for k, v := range hostMap {
		messages = append(messages, &emailq.Msg{
			From: msg.From,
			Host: k,
			To:   v,
			Data: msg.Data,
		})
	}

	return messages
}

func sendLoop(tick <-chan time.Time) {
	err := q.Recover()
	if err != nil {
		log.Println("Error recovering:", err, debug.Stack())
	}

	for {

		for {
			keys, messages, err := q.PopBatch(50)
			if err != nil {
				log.Print(err)
			}

			// nothing else to send, awesome!
			if len(keys) == 0 {
				break
			}

			grouped := groupByHost(keys, messages)

			for host, batch := range grouped {
				go sendBatch(host, batch)
			}
		}

		// wait for signal or tick
		select {
		case <-tick:
		case <-signal:
			time.Sleep(3 * time.Second) // grace period
		}
	}
}

type msgWithKey struct {
	key []byte
	msg *emailq.Msg
}

func sendBatch(host string, messages []msgWithKey) {
	if host == "example.com" {
		log.Println("Skipping test domain:", host)

		for _, m := range messages {
			finish(m.key, m.msg, nil, nil)
		}

		return
	}

	c := sender.NewConnection(localname, sender.WithDKIM(signers))
	defer func() {
		if c.Usable() {
			c.Quit()
		}
	}()

	for i, m := range messages {
		// Connect for the first message, and again after a failure that cost the session.
		if !c.Usable() {
			c.Close()

			log.Println("Connecting to", host)

			// Not reaching or greeting the server is no verdict on the messages: retry them all.
			if err := connect(c, host); err != nil {
				for _, rest := range messages[i:] {
					log.Printf("Sending failed for %v: %v\n", rest.msg.To, err)
					finish(rest.key, rest.msg, rest.msg.To, nil)
				}

				return
			}
		}

		if m.msg.Retry == 0 {
			log.Println("Sending email out to", m.msg.To)
		} else {
			log.Printf("Retrying (%v) email out to %v\n", m.msg.Retry, m.msg.To)
		}

		var deferred, rejected []string
		for _, r := range c.Send(m.msg) {
			log.Printf("Sending failed for %v: %v\n", r.Addr, r.Err)

			if r.Permanent {
				rejected = append(rejected, r.Addr)
			} else {
				deferred = append(deferred, r.Addr)
			}
		}

		finish(m.key, m.msg, deferred, rejected)
	}
}

func connect(c *sender.Connection, host string) error {
	if err := c.Open(host); err != nil {
		return err
	}

	if err := c.Hello(); err != nil {
		c.Close()
		return err
	}

	return nil
}

func groupByHost(keys [][]byte, messages []*emailq.Msg) map[string][]msgWithKey {
	var result = make(map[string][]msgWithKey)

	for i, key := range keys {
		msg := messages[i]

		result[msg.Host] = append(result[msg.Host], msgWithKey{key: key, msg: msg})
	}

	return result
}

// finish takes a message off the outgoing queue after a send attempt: deferred recipients are
// retried later, rejected ones dead-lettered, and the rest were delivered.
func finish(key []byte, msg *emailq.Msg, deferred, rejected []string) {
	// scalemail-report counts both lines as dead letters.
	if len(rejected) > 0 {
		log.Println("Dead-lettered, refused by the server:", rejected)
	}

	// Settle counts only an attempt that reached nobody as a retry.
	if len(deferred) > 0 && msg.Retry == maxRetries && len(deferred)+len(rejected) == len(msg.To) {
		log.Println("Maximum retries reached:", deferred)
		rejected = append(rejected, deferred...)
		deferred = nil
	}

	if err := q.Settle(key, deferred, rejected); err != nil {
		log.Println("Error settling message:", err)
	}

	// Settle queues the rest of a partly delivered message to go now.
	if len(deferred) > 0 && len(deferred)+len(rejected) < len(msg.To) {
		wake()
	}
}

// parses one -dkim flag value and registers its signer; a bad key is logged and that domain goes unsigned
func addDKIM(value string) error {
	parts := strings.SplitN(value, ":", 3)
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return fmt.Errorf("expected domain:selector:keyfile, got %q", value)
	}

	domain, selector, keyfile := strings.ToLower(parts[0]), parts[1], parts[2]

	key, err := readDKIMKey(keyfile)
	if err != nil {
		log.Printf("Could not parse DKIM Private key for %v, its emails will not be signed: %v\n", domain, err)
		return nil
	}

	signers[domain] = sender.NewSigner(domain, selector, key)
	log.Println("DKIM signing enabled for", domain, "selector", selector)

	return nil
}

func readDKIMKey(filename string) (crypto.Signer, error) {
	buf, err := ioutil.ReadFile(filename)
	if err != nil {
		return nil, err
	}

	block, _ := pem.Decode(buf)
	if block == nil {
		return nil, fmt.Errorf("could not decode PEM file %v", filename)
	}

	key, err := x509.ParsePKCS1PrivateKey(block.Bytes)
	if err != nil {
		return nil, err
	}

	return key, nil
}
