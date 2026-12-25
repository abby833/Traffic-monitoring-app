# Traffic Monitoring

A client-server system written in C for real-time road traffic monitoring, incident reporting, dynamic speed limit notifications, and distributing information to subscribers (weather, sports, fuel prices).

## Architecture and Features

- **Concurrent Server (I/O Multiplexing):** single-threaded implementation using `epoll` and non-blocking sockets (`O_NONBLOCK`), with a per-client send buffer (`send_buf` + `EPOLLOUT`) to avoid blocking on slow clients.
- **Interactive Client (`poll`):** simultaneously monitors keyboard input (`STDIN_FILENO`) and the server socket, automatically sending periodic speed updates (every 60 seconds by default).
- **Binary Framed Protocol:** handles TCP message fragmentation and coalescing using a fixed 5-byte header (`4-byte length` in network byte order + `1-byte message type`) followed by the payload.
- **Road and Restriction Management (`roads.h` / `roads.c`):**
  - Stored in a hash table (`djb2` hash function, `O(1)` lookup).
  - Separate doubly linked list (`restricted_head`) for efficiently checking expired restrictions.
  - Automatic speed restrictions applied in case of an incident (`30 km/h`) or a traffic jam detected from vehicle speeds (`20 km/h`), with automatic reversion to the normal limit upon expiration.
- **Subscriptions (Publish-Subscribe):** managed via bitmasks (`SUB_WEATHER`, `SUB_SPORTS`, `SUB_FUEL`), with immediate delivery upon subscribing and periodic updates from `info.txt`.
- **Signals and Logging:** graceful shutdown on `SIGINT`/`SIGTERM` (full memory cleanup), live reloading of configuration files on `SIGHUP`, and timestamped incident logging to `incidents.log`.

## Project Structure

```text
.
├── traffic-monitor/
│   ├── protocol.h       # Message types and framing definitions
│   └── protocol.c       # pack_frame, write_all, sendframe, try_extract_frame
├── extract_frame/
│   ├── server.c         # Non-blocking TCP server using epoll
│   ├── roads.h / .c     # Hash table for roads and active restrictions list
│   └── client.c         # TCP client using poll with automatic speed updates
├── info.txt             # Subscriber information (WEATHER, SPORTS, FUEL)
├── roads.txt            # Streets and initial speed limits
└── incidents.log        # Automatically generated log of reported incidents
