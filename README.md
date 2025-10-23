# Delayed Echo

## Overview

This implements a custom TCP protocol server and client in Rust using Tokio.
Each client can send multiple commands over the same TCP connection.

Each command consists of:

**Delay**: 4-byte big-endian integer in seconds

**Payload**: arbitrary bytes except `\n`

**Delimiter**: `\n`

The server replies with the payload after the specified delay.

Multiple delayed responses can overlap and arrive out-of-order.

## Echo Behavior

The delay behavior can be seen in two different ways.

1. Reply the message _after_ reading the entire payload, and then applying delay
2. Reply the message right after the delay _without_ waiting for whole message to come

### Option 1 : implemented in `master` branch

The default server behavior is to wait till the end of message (`\n`)
and then replay back the message. But that also means that, if the client is slow, and sends the messages in parts,
the echo could be more than the specified delay.

Example:

Client sends:
```
T0: delay = 1s
<waits for 3s>
T3: sends message: Hello
<waits for 5s>
T8: sends message: World\n
```

Server response:
```
<waits till reading of complete message>
<waits for 1s delay>
T9: replays message: Hello World
```

So, the client sees the message at 9th second, not on 1st second.


### Option 2 : implemented in `streaming` branch

In this behavior, the server doesn't wait till the end of the whole message,
but starts sending whatever it has got, right after the delay.

So there is a continuous bi-directional communication between server and client.

Sample logs from the test:

```
[1761206181.177] Server listening on 127.0.0.1:5004
[1761206181.280] Sent 1s delay at t=0.0s
[1761206181.280] Sent 'Hello' at t=0.0s
[1761206181.280] New connection from 127.0.0.1:50191
[1761206181.280] [Producer] Read delay: 1s
[1761206181.280] [Producer] Read 5 bytes: "Hello"
[1761206181.280] [Consumer] Waiting 1s before echoing...
[1761206182.282] [Consumer] Delay passed, now echoing
[1761206182.282] [Consumer] Echoing 5 bytes: "Hello"
[1761206182.282] Received "Hello" at t=1.0s
[1761206183.281] Sent ' World' at t=2.0s
[1761206183.281] [Producer] Read 6 bytes: " World"
[1761206183.281] [Consumer] Echoing 6 bytes: " World"
[1761206183.282] Received " World" at t=2.0s

```


This is achieved by using an internal buffer on the server side
and decoupling reading from TCP stream and writing back to the stream.

## Build & Run

`cargo build`

`cargo test`

Run as server: 

`cargo run -- server`

Run client (which is just a test):

`cargo run -- client`

## Manual test

You can manually send a single command using netcat:

`printf "\x00\x00\x00\x02Hello\n\x00\x00\x00\x03World\n" | nc 127.0.0.1 3000`


## Nice to have

1. Simplifying errors using `anyhow`
2. Combining both Option 1 and Option 2 written above, in a server configuration -- so that server starts in that particular mode.
3. Turmoil based simulation tests - although probably not required as unit tests cover it