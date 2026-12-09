# syntax=docker/dockerfile:1
FROM alpine:3.23.3 AS sqlite-build
RUN apk add --no-cache build-base
WORKDIR /build
# SQLite 3.55.0, verified against the SHA3-256 on sqlite.org/download.html.
ADD --checksum=sha256:c3408626159420e3096ff78825648787eb92e3e1250ecbae1ea096cfeb1fd782 https://www.sqlite.org/2026/sqlite-amalgamation-3550000.zip sqlite.zip
RUN unzip -q sqlite.zip \
    && cc -Os -o /sqlite3 sqlite-amalgamation-3550000/shell.c sqlite-amalgamation-3550000/sqlite3.c -ldl -lpthread -lm \
    && /sqlite3 --version

FROM alpine:3.23.3
RUN addgroup -g 10001 sandbox \
    && adduser -D -H -u 10001 -G sandbox sandbox \
    && mkdir /workspace /source
COPY --from=sqlite-build /sqlite3 /usr/local/bin/sqlite3
COPY --chmod=0555 docker/apply-migration docker/export-backup docker/run-in-workdir /usr/local/bin/
COPY --chmod=0444 docker/sqlite-init.sql /usr/local/share/sqlite-init.sql
RUN sed -i 's/\r$//' /usr/local/bin/apply-migration /usr/local/bin/export-backup /usr/local/bin/run-in-workdir
USER 10001:10001
WORKDIR /workspace
