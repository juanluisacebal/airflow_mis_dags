"""AI router: the DAGs ask for a capability («text-summary», «image-comic») and the configuration picks the model.

    from ai_router.variables import run

    run("text-summary", "Resume esto: ...").text
    run("image-comic", "A family sharing bread at a table").image  # bytes

core.py and providers.py know nothing about Airflow; variables.py connects them to Airflow Variables.
"""
