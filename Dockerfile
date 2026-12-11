FROM python:3.12-slim-bookworm@sha256:935c3c5b12357a7e10caa9c1e6ca5692344d97cf229832ef584be2cec9fc03df AS runtime
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
RUN mkdir /data && chown 65532:65532 /data
COPY LICENSE /usr/share/doc/rpchopper/LICENSE
COPY hopper/*.py hopper/
USER 65532:65532
ENTRYPOINT ["python", "-m", "hopper"]
CMD ["--listen", "0.0.0.0", "--database", "/data/hopper.sqlite3"]

FROM runtime AS tests
COPY tests/*.py tests/
ENTRYPOINT ["python", "-W", "error::ResourceWarning", "-m", "unittest", "discover", "-v", "-s", "tests"]
CMD []
