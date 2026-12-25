# Monitorizarea Traficului (A)

Sistem client-server în C pentru monitorizarea traficului rutier în timp real, raportarea incidentelor, notificarea dinamică a restricțiilor de viteză și distribuirea de informații către abonați (vreme, sport, combustibili).

## Arhitectură și funcționalități

* **Server concurent (I/O Multiplexing):** implementat single-threaded cu `epoll` și socket-uri non-blocking (`O_NONBLOCK`), cu buffer de trimitere per client (`send_buf` + `EPOLLOUT`) pentru a nu bloca pe clienți lenți.
* **Client interactiv (`poll`):** monitorizează simultan tastatura (`STDIN_FILENO`) și socket-ul serverului, trimițând automat actualizări periodice de viteză (implicit la 60 de secunde).
* **Protocol binar cu framing:** rezolvă fragmentarea și lipirea mesajelor TCP printr-un header fix de 5 octeți (`4 bytes lungime` în network byte order + `1 byte tip mesaj`) urmat de payload.
* **Gestiunea străzilor și restricțiilor (`roads.h` / `roads.c`):**
  * Stocare în hash table (funcție `djb2`, căutare `O(1)`).
  * Listă dublu înlănțuită separată (`restricted_head`) pentru verificarea eficientă a expirării restricțiilor.
  * Aplicare automată de restricții de viteză în caz de incident (`30 km/h`) sau blocaj detectat din viteza mașinilor (`20 km/h`) și revenire automată la limita normală după expirare.
* **Abonamente (Publish-Subscribe):** gestionate pe biți (`SUB_WEATHER`, `SUB_SPORTS`, `SUB_FUEL`), cu trimitere imediată la abonare și notificări periodice din `info.txt`.
* **Semnale și logging:** oprire curată pe `SIGINT`/`SIGTERM` (eliberare completă a memoriei), reîncărcare live a fișierelor de configurare pe `SIGHUP` și salvare a incidentelor cu timestamp în `incidents.log`.

## Structura proiectului

```text
.
├── traffic-monitor/
│   ├── protocol.h       # Definirea tipurilor de mesaje și a framing-ului
│   └── protocol.c       # pack_frame, write_all, sendframe, try_extract_frame
├── extract_frame/
│   ├── server.c         # Serverul TCP non-blocking cu epoll
│   ├── roads.h / .c     # Hash table pentru străzi și lista de restricții active
│   └── client.c         # Clientul TCP cu poll și update automat de viteză
├── info.txt             # Informații pentru abonați (WEATHER, SPORTS, FUEL)
├── roads.txt            # Străzi și limite de viteză inițiale
└── incidents.log        # Jurnal generat automat cu incidentele raportate
