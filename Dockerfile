FROM docker.m.daocloud.io/library/node@sha256:d649c27dae7ba0137b3cef5dd75baa422c08dc3d9e3fc0c23dfb172dc3cc6436 AS frontend-build

WORKDIR /app/frontend
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci
COPY frontend/ ./
RUN npm run build

FROM docker.m.daocloud.io/library/python@sha256:229a2c5bfa27522db7815ea81f9bed70af17ccb9de9fc7ad142b1877b5830d36 AS runtime

ARG LGP_RUNTIME_UID=10001
ARG LGP_RUNTIME_GID=10001

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    LGP_FRONTEND_DIST=/app/frontend/dist \
    LGP_LEDGER_PATH=/app/var/lightrag-ledger.duckdb \
    LGP_ANALYTICS_ROOT=/app/var/analytics

WORKDIR /app
COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir .
COPY --from=frontend-build /app/frontend/dist ./frontend/dist
COPY --chmod=0755 scripts/deployment ./scripts/deployment

RUN if ! getent group "${LGP_RUNTIME_GID}" >/dev/null; then \
      groupadd --gid "${LGP_RUNTIME_GID}" kgctl; \
    fi \
    && if ! getent passwd "${LGP_RUNTIME_UID}" >/dev/null; then \
      useradd --create-home --uid "${LGP_RUNTIME_UID}" \
        --gid "${LGP_RUNTIME_GID}" kgctl; \
    fi \
    && mkdir -p /app/var \
    && chown -R "${LGP_RUNTIME_UID}:${LGP_RUNTIME_GID}" /app/var

USER ${LGP_RUNTIME_UID}:${LGP_RUNTIME_GID}
EXPOSE 9680
ENTRYPOINT ["kgctl"]
CMD ["serve", "--host", "0.0.0.0", "--port", "9680"]
