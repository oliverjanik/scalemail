package daemon

import (
	"net"
	"net/smtp"
	"net/textproto"
	"reflect"
	"testing"
)

// session runs converse on one end of a pipe and returns an SMTP client on the other end, plus
// the messages handed to the handler.
func session(t *testing.T) (*smtp.Client, *[]Msg) {
	t.Helper()

	var got []Msg
	HandleFunc(func(m *Msg) { got = append(got, *m) })

	server, client := net.Pipe()
	go func() {
		defer server.Close()
		defer func() { recover() }() // converse panics when the client hangs up mid-command
		converse(textproto.NewConn(server))
	}()

	c, err := smtp.NewClient(client, "localhost")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })

	return c, &got
}

func send(t *testing.T, c *smtp.Client, from string, to ...string) {
	t.Helper()

	if err := c.Mail(from); err != nil {
		t.Fatal(err)
	}
	for _, addr := range to {
		if err := c.Rcpt(addr); err != nil {
			t.Fatal(err)
		}
	}
	w, err := c.Data()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("Subject: test\r\n\r\nfor " + to[0] + "\r\n")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// A relay that delivers several messages on one session (as scalemail's own sendBatch does) must
// get each message for its own recipients, not for every recipient so far.
func TestEachMessageOnASessionKeepsItsOwnRecipients(t *testing.T) {
	c, got := session(t)

	send(t, c, "a@example.com", "one@example.org")
	send(t, c, "b@example.com", "two@example.org", "three@example.org")
	send(t, c, "c@example.com", "four@example.org")

	want := []struct {
		from string
		to   []string
	}{
		{"a@example.com", []string{"one@example.org"}},
		{"b@example.com", []string{"two@example.org", "three@example.org"}},
		{"c@example.com", []string{"four@example.org"}},
	}

	if len(*got) != len(want) {
		t.Fatalf("handler got %d messages, want %d", len(*got), len(want))
	}
	for i, w := range want {
		m := (*got)[i]
		if m.From != w.from || !reflect.DeepEqual(m.To, w.to) {
			t.Errorf("message %d: from %q to %v, want from %q to %v", i+1, m.From, m.To, w.from, w.to)
		}
	}
}

// RSET abandons the transaction: recipients given before it are not carried into the next message.
func TestResetDropsEarlierRecipients(t *testing.T) {
	c, got := session(t)

	if err := c.Mail("a@example.com"); err != nil {
		t.Fatal(err)
	}
	if err := c.Rcpt("abandoned@example.org"); err != nil {
		t.Fatal(err)
	}
	if err := c.Reset(); err != nil {
		t.Fatal(err)
	}

	send(t, c, "a@example.com", "kept@example.org")

	if len(*got) != 1 || !reflect.DeepEqual((*got)[0].To, []string{"kept@example.org"}) {
		t.Fatalf("handler got %+v, want one message to kept@example.org", *got)
	}
}
