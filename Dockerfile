FROM python:3.11-slim

WORKDIR /workspace
COPY pyproject.toml README.md ./
COPY src ./src
COPY tests ./tests

ENV PYTHONPATH=/workspace/src
RUN python -m unittest discover -s tests -v

ENTRYPOINT ["python", "-m", "de_rl_eval"]
CMD ["verify-all"]
