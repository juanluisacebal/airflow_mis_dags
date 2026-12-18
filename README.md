# airflow_mis_dags

Mis DAGs de Airflow, separados por versión:

- `airflow2/dags/`: Airflow 2
- `airflow3/dags/`: Airflow 3

Se sincronizan solos con `main`: basta con hacer push.

## CI

`.github/workflows/ci.yml`: `ruff` y `pytest` (con Whisper `tiny` y voz sintética de `espeak-ng`), y
que la carpeta `airflow3/dags` importa sin errores en la misma versión de Airflow que airflow3.

```bash
pip install -r requirements-dev.txt && pytest
```

## airflow3: `devocionales_pipeline`

Devocionales de Emilio Parra (Paz y Esperanza Albacete): episodio nuevo → transcripción → puntos
clave → artículo en https://pazyesperanzaalbacete.es/devocionales mediante un PR al repo de la web.

- **Cuándo:** a las 07:00 y a las 19:00 (Europe/Madrid). Se puede lanzar a mano desde la UI.
- **De dónde:** el RSS del programa en Spotify for Creators (`rss_url`, vacío hasta que se active: el
  DAG lo anota en el log y sigue) y el buzón «Subir devocional» del admin de la web (API privada con token).
- **Transcripción:** servicio `transcriber` del stack airflow3 (faster-whisper `medium`, CPU int8; ver
  `airflow-server/transcriber`). **Resumen:** Gemini Flash por su API compatible con OpenAI, 5-8 puntos
  solo con lo que dice la transcripción (lo dudoso, `[no claro]`).
- **Publicación:** Markdown en `src/content/devocionales/` de `juanluisacebal/es.pazyesperanzaalbacete`
  en un PR con auto-merge. Si la transcripción es muy corta, falta el resumen o algún punto no se apoya
  en la transcripción, el PR se queda abierto para revisarlo y el buzón lo marca «revisar».
- **Configuración** (Variable `devocionales_config`, JSON; el DAG la crea con los valores por defecto
  la primera vez): ver `airflow3/dags/devocionales/config.py`.
- **Secretos** (Variables enmascaradas que vienen del `.env` del servidor, nunca de este repo, que es
  público y que la UI enseña a cualquiera que entre con GitHub): `devocionales_gemini_api_key`,
  `devocionales_github_token` (fine-grained, solo el repo de la web: Contents y Pull requests en
  escritura), `devocionales_inbox_token`. Se ponen como GitHub Secrets de `airflow-server`
  (`DEVOCIONALES_*`) y su despliegue los escribe en `~/airflow3/.env`.
- **Registro:** Variable `devocionales_state` (episodio → PR y estado), para no publicar dos veces.
  Un episodio que falla se reintenta en las siguientes ejecuciones, hasta 3 veces.
