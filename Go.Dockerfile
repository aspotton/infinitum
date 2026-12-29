# Build with make go-image-context and pass only build/go-image as context.
FROM --platform=$BUILDPLATFORM alpine:3.22 AS base
RUN mkdir -p /data /config && chmod 0700 /data

FROM scratch
ARG TARGETARCH
COPY --from=base /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=base --chown=10001:10001 /data /data
COPY --from=base /config /config
COPY linux-${TARGETARCH}/infinitum /infinitum
USER 10001:10001
ENV INFINITUM_CONFIG=/config/config.yaml TMPDIR=/data
EXPOSE 8789
HEALTHCHECK --interval=15s --timeout=5s --start-period=5s --retries=3 CMD ["/infinitum","healthcheck"]
ENTRYPOINT ["/infinitum"]
CMD ["serve","--listen","0.0.0.0:8789","--record-db","/data/infinitum.db"]
