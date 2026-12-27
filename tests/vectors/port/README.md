# Vectors of the port's protocol

One frame, or one opening, a file: its bytes and what they mean, or the code they
end a stream with. They are written from the protocol page, never from the output
of a program under test, and every implementation of the protocol reads the same
files. The file's name is the vector's `name` in lower case, each run of other
characters an underscore.

```json
{
  "name": "problem closed",
  "from": "ingest",
  "bytes": "08 00 00 00 83 00 00 00 00 10 00 00 00 00 00 00",
  "means": {
    "kind": "PROBLEM_CLOSED",
    "fact": 4096
  }
}
```

- `from`: who sends it, `client` or `ingest`. It decides which kinds the reader
  takes: a frame of `ingest` sent by a client is code 2.
- `bytes`: in hex, the padding included. A frame with a LENGTH over the limit is
  given by its first 8 bytes, which are enough to refuse it.
- `means`: the page's fields. A writer given the meaning writes `bytes`, and a
  reader given `bytes` reads the meaning. `kind` is the page's name, or `OPENING`.
  Of a NOTIFICATION `group` is there only when `about` is 0, as in the bytes.
  Of a BUNDLE `log_id` is its 16 bytes in hex, and `fact_kind` a number, which decides
  whether the content is a `definition` or a `check`. Its reports are under `facts`.
- `ends_with`, in place of `means`: the code of STREAM_ENDED that `ingest`
  answers with. 1 is an opening, the others are frames. A frame `from` `ingest`
  has it too: the body does not follow the page, and a client must not accept it.
- An `f64` is a number, or a string of the 16 hex digits of its bits, the most
  significant first, where JSON has no number for it (NaN, the infinities) or a
  reader of JSON may lose it (-0.0).
- Integers go up to 2^64 - 1: a reader that takes them for `f64` loses digits.

## Exchanges

A file of `exchanges/` is a whole stream: what the client sends and what `ingest`
answers, frame by frame and in this order. In short:

```json
{
  "name": "a failure opens the delivery problem and a delivery closes it",
  "given": {
    "problem": "33 33 00 00 00 00 00 00"
  },
  "steps": [
    {
      "says": "what this step shows, for people",
      "client": [
        {
          "kind": "DELIVERED",
          "bytes": "..."
        }
      ],
      "ingest": [
        {
          "kind": "PROBLEM_CLOSED",
          "bytes": "08 00 00 00 83 00 00 00 33 33 00 00 00 00 00 00"
        }
      ]
    }
  ]
}
```

- `steps`: the client sends all of `client`, then reads all of `ingest`, and nothing
  else comes before it sends again.
- `given`: the values that are the log's own, as they stand in the bytes. A test of a
  client plays the file as it is. A test of an `ingest` puts the values of its own log
  in their place: they have the same size.
- The TEXT of a refusal and of STREAM_ENDED is for people, and each `ingest` has its own. A
  test of an `ingest` compares everything else, and that there is a text.
- A STREAM_ENDED is the last frame of its exchange: the stream is closed behind it, and what
  the client sent after the frame to blame is not read.

The exchanges with a BUNDLE start from another state and have a directory of their own,
[`bundle_exchanges/`](bundle_exchanges/README.md).

At the start `ingest` owes two notifications and no problem is open: the check `cpu`
fires for `host="a"` (`alert_of_a`) and then for `host="b"` (`alert_of_b`).
