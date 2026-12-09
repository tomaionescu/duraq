# The broker for queue-chaos (DESIGN.md 12): the duraq server on port 7711 of every address, data in /data.
# Build from the repository root, which .dockerignore cuts down to duraq/:
#     docker build -t duraq:chaos -f chaos/Dockerfile .
FROM python:3.14-slim@sha256:899ff50f6b1ef40ab90e5e2007005f73a36ffc4d40bfcfc47f650a211447dc5c
WORKDIR /app
COPY duraq/ duraq/
# The server needs no root: it writes only /data.
RUN useradd --system duraq && mkdir /data && chown duraq /data
USER duraq
# docker restart (the harness's broker-restart) kills the server, as the KILL test does, instead of stopping it.
STOPSIGNAL SIGKILL
EXPOSE 7711
# The harness counts a dead job as lost, so jobs are never dead in practice.
CMD ["python", "-m", "duraq", "serve", "--dir", "/data", "--host", "0.0.0.0", "--port", "7711", "--max-attempts", "1000"]
