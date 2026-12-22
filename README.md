# caddy-accesslog2geomap

Shows connections from a Caddy JSON access log on a world map. The backend
parses the log, geocodes client IPs with MaxMind GeoLite2, and streams
aggregated snapshots to the browser over SSE; the OpenLayers frontend draws
one RAG-colored point per client location plus arcs to the server.

## Run

```yaml
services:
  geoip:
    image: maxmindinc/geoipupdate
    restart: always
    environment:
      - GEOIPUPDATE_ACCOUNT_ID=xxxx  # MaxMind credentials
      - GEOIPUPDATE_LICENSE_KEY=xxxx  # MaxMind credentials
      - GEOIPUPDATE_EDITION_IDS=GeoLite2-ASN GeoLite2-City GeoLite2-Country
      - GEOIPUPDATE_FREQUENCY=168
    volumes:
      - ./geoip:/usr/share/GeoIP
    networks:
      - net
    mem_limit: 500m
    cpus: 1

  app:
    image: ghcr.io/knrdl/caddy-accesslog2geomap:edge
    restart: always
    hostname: caddy-accesslog2geomap
    environment:
      - LOG_FILE=/logs/access.log
      - SERVER_DOMAIN_NAME=example.org  # external DNS name for server location
    volumes:
      - ./geoip:/geoip:ro
      - ./logs:/logs:ro
    ports:
      - "80800:8080"
    networks:
      - net
    mem_limit: 1g
    cpus: 0.5

networks:
  net
```

## Environment variables

| Variable | Default | Description |
|---|---|---|
| `LOG_FILE` | `/logs/access.log` | Caddy JSON access log to tail |
| `GEOIP_DIR` | `/geoip` | Directory containing `GeoLite2-City.mmdb` |
| `SERVER_DOMAIN_NAME` | — | DNS name of this server, resolved and geocoded for the map marker |
| `POLL_INTERVAL` | `2.0` | Seconds between log file checks |
| `HTTP_PORT` | `8080` | Port the app listens on |

