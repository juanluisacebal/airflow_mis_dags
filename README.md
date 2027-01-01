# airflow_mis_dags

Mis DAGs de Airflow, separados por versión:

- `airflow2/dags/`: Airflow 2
- `airflow3/dags/`: Airflow 3

Se sincronizan solos con `main`: basta con hacer push.

Los correos de los avisos de `airflow2` van en dos Variables: `email_notification` (quién los recibe, separados
por comas) y `email_from` (remitente; vacía, el usuario de la conexión `smtp_default`).

## CI

`.github/workflows/ci.yml`: `ruff` y `pytest` (con Whisper `tiny` y voz sintética de `espeak-ng`), y
que la carpeta `airflow3/dags` importa sin errores en la misma versión de Airflow que airflow3.

```bash
pip install -r requirements-dev.txt && pytest
```

`requirements-dev.txt` va cerrado con versiones y hashes. Para cambiar una dependencia, edita `requirements-dev.in` y
regenéralo: `uv pip compile requirements-dev.in --universal --python-version 3.12 --generate-hashes --only-binary :all:
-o requirements-dev.txt`.

## airflow3: `devocionales_pipeline`

Devocionales de Emilio Parra (Paz y Esperanza Albacete): episodio nuevo → transcripción → puntos
clave → artículo en la web de la iglesia mediante un PR a su repo.

- **Cuándo:** a las 07:00 y a las 19:00 (Europe/Madrid). Se puede lanzar a mano desde la UI.
- **De dónde:** el RSS del programa en Spotify for Creators (`rss_url`, vacío hasta que se active: el
  DAG lo anota en el log y sigue) y el buzón «Subir devocional» del admin de la web (API privada con token).
- **Transcripción:** servicio `transcriber` del stack airflow3 (faster-whisper `medium`, CPU int8; ver
  `airflow-server/transcriber`). **Resumen:** el router de IA (abajo), con Gemini, 5-8 puntos
  solo con lo que dice la transcripción (lo dudoso, `[no claro]`).
- **Publicación:** Markdown en `src/content/devocionales/` del repo de la web
  en un PR con auto-merge. Si la transcripción es muy corta, falta el resumen o algún punto no se apoya
  en la transcripción, el PR se queda abierto para revisarlo y el buzón lo marca «revisar».
- **Configuración** (Variable `devocionales_config`, JSON; el DAG la crea con los valores por defecto
  la primera vez): ver `airflow3/dags/devocionales/config.py`. Las direcciones de la web no están en este repo,
  que es público: hay que poner `inbox_url` (`https://<web>/api/devocionales/buzon`) y `github_repo`
  (`dueño/repo`). Sin ellas, los DAGs avisan en el log y no hacen nada.
- **Secretos** (Variables enmascaradas que vienen del `.env` del servidor, nunca de este repo, que es
  público y que la UI enseña a cualquiera que entre con GitHub): `devocionales_gemini_api_key`,
  `devocionales_github_token` (fine-grained, solo el repo de la web: Contents y Pull requests en
  escritura), `devocionales_inbox_token`. Se ponen como GitHub Secrets de `airflow-server`
  (`DEVOCIONALES_*`) y su despliegue los escribe en `~/airflow3/.env`.
- **Registro:** Variable `devocionales_state` (episodio → PR y estado), para no publicar dos veces.
  Un episodio que falla se reintenta en las siguientes ejecuciones, hasta 3 veces.

## airflow3: router de IA (`ai_router`)

Los DAGs piden una capacidad y la configuración decide qué proveedor y modelo la hace, solo con capas gratuitas:

```python
from ai_router.variables import run

run("text-summary", "Resume esto: ...").text
run("image-comic", "A family sharing bread at a table").image  # bytes
```

Lo usan los dos DAGs de devocionales:

| Alias | Para qué | Proveedor por defecto |
|---|---|---|
| `text-summary` | resumen, revisión y escena de cada imagen | Gemini Flash, luego Flash Lite y Gemma |
| `text-correction` | corregir palabras mal transcritas | Gemini Flash Lite y Gemma |
| `image-comic` | ilustraciones | Cloudflare Workers AI (FLUX) |

El modelo de imagen elegido en el admin de la web manda sobre el orden de `image-comic`.

- **Claves:** las que ya usan los devocionales (`devocionales_gemini_api_key` y `devocionales_cf_ai_token`).
- **Servicio compartido:** si la Variable `ai_router_url` tiene la dirección del router común a todos los proyectos
  (`http://ai-router:8080`), los DAGs lo usan a él, y sus modelos, claves y cuotas se cambian allí, no aquí. Vacía o
  sin crear, se usa el router de este repo, que es lo que explican los puntos siguientes. El token (`ai_router_token`)
  lo pone el despliegue de `airflow-server`.
- **Configuración:** Variable `ai_router_config` (JSON), que se edita en la UI sin desplegar. Se crea sola en
  la primera ejecución, con los modelos que tuviera `devocionales_config`, que desde entonces ya no los decide. Todos los campos se explican en `airflow3/dags/ai_router/config.py`.
- **Orden:** prueba las rutas de cada alias (`proveedor/modelo`) de arriba abajo. Con cuota agotada, 429, 5xx o un
  modelo retirado pasa a la siguiente; si solo falta esperar un poco, espera (`max_wait_s`). A un modelo saturado
  le vuelve a preguntar antes de cambiar (`busy_retries`, `busy_wait_s`).
- **Cuotas:** por minuto, por día y en unidades del proveedor (neuronas), en la Variable `ai_router_usage`. Si no
  queda ninguna ruta, lanza `Unavailable` con la hora a la que volver a probar (`retry_at`).
- **Estadísticas:** cada llamada deja una línea en `logs/ai_router/` (hora, DAG, alias, modelo, resultado, duración
  y unidades) y los límites y contadores del día. Las lee la pestaña IA del panel. Nunca lleva textos, claves ni direcciones.
- **De pago, nunca sin permiso:** un proveedor sin `"free": true` se salta mientras no lleve `"allow_paid": true`.
- **Mismo estilo en un cómic:** `run("image-comic", "...", route=resultado.route)` no cambia de modelo a mitad.
- **Privacidad:** las capas gratuitas pueden usar lo que se les envía. Nada de datos de personas ni de clientes.
- **Probarlo:** lanza a mano el DAG `ai_router_check`. No publica nada y dice qué modelo ha contestado a cada alias.

Un proveedor de texto compatible con OpenAI se añade solo con configuración, más la Variable con su clave:

```json
"nvidia": {
  "kind": "openai",
  "base_url": "https://integrate.api.nvidia.com/v1",
  "key_variable": "nvidia_api_key",
  "free": true,
  "rpm": 40
}
```

Uno de imágenes con una API distinta de la de Cloudflare necesita además una función en `ai_router/providers.py`.

## airflow3: cupo diario de GitHub Actions (`actions_quota_gate`)

Reparte el uso de GitHub Actions incluido en el plan (18 $ al mes en Pro) entre los días del mes. Lo que un día se
gasta de más se descuenta de los siguientes, y lo que sobra se acumula.

- **Cada 10 minutos** suma lo gastado por los repos privados, con el precio de cada sistema operativo y cada job
  redondeado al minuto. Sin saldo pone la variable `CI_CUPO` de cada repo en `agotado`; con saldo, en `abierto`.
  En `CI_CUPO_HASTA` deja la próxima fecha con saldo, que el job `cupo` enseña al fallar.
- **Con `agotado`**, el job `cupo` de cada workflow falla al empezar y el resto no arranca. Lo que ya está en marcha
  termina.
- **Cola:** al abrirse el día (1:00 en invierno, 2:00 en verano) relanza las ejecuciones frenadas de una en una, solo
  la última de cada rama y primero lo que ya está en la rama principal. Hasta las 18:00 usa como mucho la mitad del
  saldo con el que empezó el día.
- **Urgente:** «Re-run all jobs» en GitHub, lanzar el workflow a mano o `[urgente]` en el commit o en el título de la PR.
- **Poner el freno en un repo:** `python scripts/add_quota_gate.py < deploy.yml > con-freno.yml`.
- **Token:** Variable `actions_quota_token` (GitHub Secret `ACTIONS_QUOTA_TOKEN` de `airflow-server`), fine-grained, con
  Actions y Variables en escritura y Contents en lectura. Los repos que cubre el token son los que se controlan.
- **Apagarlo:** pausar el DAG y borrar `CI_CUPO` de los repos, o ponerla en `abierto`.
- **Privacidad:** el estado va en `actions_quota_secret_state`, que Airflow enmascara, y el log no escribe nombres de repos.
