
from pathlib import Path

from dagster import AssetKey, Definitions, asset
from dagster_dbt import (
    DagsterDbtTranslator,
    DbtCliResource,
    DbtProject,
    dbt_assets,
)

from data_pipeline.ingestion.bcb_sgs import run_pipeline


DBT_PROJECT_DIR = Path(__file__).resolve().parents[3] / "dbt_project"

dbt_project = DbtProject(
    project_dir=DBT_PROJECT_DIR,
)

dbt_resource = DbtCliResource(
    project_dir=DBT_PROJECT_DIR,
)




class BcbDbtTranslator(DagsterDbtTranslator):
    """Conecta os modelos Silver à ingestão Bronze."""

    def get_asset_spec(self, manifest, unique_id, project):
        asset_spec = super().get_asset_spec(
            manifest,
            unique_id,
            project,
        )

        resource = manifest["nodes"].get(unique_id)

        if resource and resource["resource_type"] == "model":
            parents = resource.get("depends_on", {}).get("nodes", [])

            # Adiciona a ingestão apenas aos modelos que leem fontes dbt.
            has_bronze_source = any(
                parent.startswith("source.")
                for parent in parents
            )

            if has_bronze_source:
                asset_spec = asset_spec.replace_attributes(
                    deps=[
                        *asset_spec.deps,
                        AssetKey("bronze_bcb_data"),
                    ]
                )

        return asset_spec



@asset(
    group_name="ingestion",
    description="Extrai os indicadores econômicos do Banco Central e carrega na camada Bronze.",
)
def bronze_bcb_data():
    """Executa a ingestão dos dados do BCB via dlt."""
    run_pipeline()


@dbt_assets(
    manifest=dbt_project.manifest_path,
    project=dbt_project,
    dagster_dbt_translator=BcbDbtTranslator(),
)
def dbt_models(context, dbt: DbtCliResource):
    """Executa os modelos de transformação do dbt."""
    yield from dbt.cli(["build"], context=context).stream()


defs = Definitions(
    assets=[
        bronze_bcb_data,
        dbt_models,
    ],
    resources={
        "dbt": dbt_resource,
    },
)
