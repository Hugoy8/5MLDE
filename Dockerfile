# Image unique du projet : API de prédiction et worker Prefect (mêmes dépendances verrouillées).
FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:0.11.19 /uv /bin/uv
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH=/opt/venv/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    MLFLOW_DISABLE_AGENT_HINT=1

WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev
COPY configs ./configs
COPY policies ./policies
COPY data/manifest.json ./data/manifest.json
COPY src ./src
COPY api ./api
COPY main.py atelier.py qualify.py select_model.py predict.py ./

# Utilisateur non root ; /data reçoit le volume des données (téléchargées au démarrage).
RUN useradd --create-home --uid 1000 app && mkdir /data && chown app /data
USER app
ENV BIKESHARE_DATA_DIR=/data

ARG GIT_COMMIT=dev
# Git n'est pas installé : la révision tracée vient de GIT_COMMIT, et GitPython (importé
# par MLflow) ne doit pas noyer les journaux sous son avertissement de démarrage.
ENV GIT_COMMIT=$GIT_COMMIT \
    GIT_PYTHON_REFRESH=quiet
EXPOSE 8000
CMD ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"]
