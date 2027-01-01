# pion/sctp v1.11.1, with one change

A copy of [pion/sctp](https://github.com/pion/sctp) v1.11.1 (MIT, see `LICENSE`), without its
examples. The change, in `association.go`: a FORWARD TSN goes out for a SACK at most every 100 ms.

Before, every SACK brought one on a stream without retransmissions, as WhatsApp's relay channel is,
and the peer answers every one with a SACK ([pion/sctp#505](https://github.com/pion/sctp/issues/505)).
On a link of 400 kbit/s this loop took nearly all of it, and went on after the overload was over.

Drop this copy once a release of pion/sctp has the fix (their #524 or #530).

Go applies `replace` only in the main module, so a program that uses meowcaller needs it as well:

    replace github.com/pion/sctp => github.com/yoxcu/meowcaller/third_party/sctp <version>
