Experimental SMTP server using BoltDB for persistent email queue.

Options:

- `-localname name`: the HELO name, which should match the sending IP's PTR.
- `-dkim domain:selector:keyfile`: sign mail from `domain`; repeat for each sending domain.
- `-route domain=host:port`: deliver mail for recipient `domain` to the relay at `host:port`
  instead of the domain's MX; repeat for each domain. Routed mail is not DKIM-signed here: the
  relay that delivers it signs it.
