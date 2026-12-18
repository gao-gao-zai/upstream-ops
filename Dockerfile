# Compile on the host first: pwsh -File scripts/build-host.ps1
# NewAPI proxy: add -BasePath /upstreamops-app/ to the host build.
FROM mirror.gcr.io/library/alpine:3.20
ARG TARGETARCH=amd64
RUN apk add --no-cache ca-certificates tzdata wget && \
    addgroup -g 10001 -S app && \
    adduser -u 10001 -S -G app app && \
    mkdir -p /app/data && chown -R app:app /app
WORKDIR /app
COPY host-dist/linux/${TARGETARCH}/upstream-ops /usr/local/bin/upstream-ops
USER app
EXPOSE 8418 8420
ENTRYPOINT ["upstream-ops"]
