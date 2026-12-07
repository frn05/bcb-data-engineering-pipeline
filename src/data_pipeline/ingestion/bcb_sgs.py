
import calendar
import json
import logging
import socket
import time
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import dlt

from data_pipeline.database import DATABASE_PATH, get_connection


logger = logging.getLogger(__name__)

REQUEST_TIMEOUT = 30
MAX_RETRIES = 3
RETRY_DELAY = 2

SERIES = [
    {
        "code": 433,
        "table": "ipca",
        "indicator": "IPCA",
        "initial_date": date(2020, 1, 1),
    },
    {
        "code": 432,
        "table": "selic",
        "indicator": "META_SELIC",
        "initial_date": date(2020, 1, 1),
    },
    {
        "code": 1,
        "table": "dolar",
        "indicator": "DOLAR_VENDA",
        "initial_date": date(2020, 1, 1),
    },
]


def subtract_months(reference_date: date, months: int) -> date:
    """Volta uma quantidade de meses no calendário."""

    month_index = (
        reference_date.year * 12
        + reference_date.month - 1
        - months
    )

    year, month_index = divmod(month_index, 12)
    month = month_index + 1

    day = min(
        reference_date.day,
        calendar.monthrange(year, month)[1],
    )

    return date(year, month, day)


def get_start_date(table_name: str, initial_date: date) -> date:
    """Identifica a última data carregada e calcula a janela incremental."""

    connection = get_connection()

    try:
        table_exists = connection.execute(
            """
            SELECT COUNT(*)
            FROM information_schema.tables
            WHERE table_catalog = 'bcb'
              AND table_schema = 'bronze'
              AND table_name = ?
            """,
            [table_name],
        ).fetchone()[0] > 0

        if not table_exists:
            return initial_date

        last_date = connection.execute(
            f"""
            SELECT MAX(STRPTIME(data, '%d/%m/%Y')::DATE)
            FROM bronze.{table_name}
            """
        ).fetchone()[0]

        if last_date is None:
            return initial_date

        return subtract_months(last_date, 2)

    finally:
        connection.close()


def fetch_bcb_records(url: str, indicator: str) -> list:
    """Consulta a API do BCB com timeout e tentativas automáticas."""

    request = Request(
        url,
        headers={"Accept": "application/json"},
    )

    for attempt in range(MAX_RETRIES + 1):
        try:
            with urlopen(
                request,
                timeout=REQUEST_TIMEOUT,
            ) as response:
                response_body = response.read().decode("utf-8")

            records = json.loads(response_body)

            if not isinstance(records, list):
                raise ValueError(
                    f"[{indicator}] A API retornou um JSON "
                    "em formato inesperado."
                )

            logger.info(
                "[%s] API consultada com sucesso. Registros recebidos: %s",
                indicator,
                len(records),
            )

            return records

        except HTTPError as error:
            retryable = error.code == 429 or 500 <= error.code <= 599

            if not retryable or attempt == MAX_RETRIES:
                logger.exception(
                    "[%s] Erro HTTP definitivo: %s",
                    indicator,
                    error.code,
                )
                raise

            retry_after = error.headers.get("Retry-After")

            try:
                delay = (
                    min(float(retry_after), 60)
                    if retry_after
                    else RETRY_DELAY * (2 ** attempt)
                )
            except ValueError:
                delay = RETRY_DELAY * (2 ** attempt)

            logger.warning(
                "[%s] Erro HTTP %s. Repetição %s/%s em %.1f segundos.",
                indicator,
                error.code,
                attempt + 1,
                MAX_RETRIES,
                delay,
            )

            time.sleep(delay)

        except (URLError, socket.timeout, TimeoutError) as error:
            if attempt == MAX_RETRIES:
                logger.exception(
                    "[%s] Falha de conexão após todas as tentativas.",
                    indicator,
                )
                raise

            delay = RETRY_DELAY * (2 ** attempt)

            logger.warning(
                "[%s] Falha de conexão: %s. Repetição %s/%s "
                "em %.1f segundos.",
                indicator,
                error,
                attempt + 1,
                MAX_RETRIES,
                delay,
            )

            time.sleep(delay)

    raise RuntimeError(
        f"[{indicator}] Não foi possível consultar a API do BCB."
    )


def validate_records(records: list, indicator: str) -> list:
    """Valida a estrutura e os valores recebidos da API."""

    validated_records = []

    for index, record in enumerate(records):
        if not isinstance(record, dict):
            raise ValueError(
                f"[{indicator}] Registro {index} não é um objeto JSON."
            )

        if "data" not in record or "valor" not in record:
            raise ValueError(
                f"[{indicator}] Registro {index} sem os campos "
                "'data' ou 'valor'."
            )

        record_date = record["data"]
        record_value = record["valor"]

        if not isinstance(record_date, str) or not record_date.strip():
            raise ValueError(
                f"[{indicator}] Data inválida no registro {index}."
            )

        if not isinstance(record_value, str) or not record_value.strip():
            raise ValueError(
                f"[{indicator}] Valor inválido no registro {index}."
            )

        try:
            datetime.strptime(record_date, "%d/%m/%Y")
        except ValueError as error:
            raise ValueError(
                f"[{indicator}] Data fora do formato esperado: "
                f"{record_date}"
            ) from error

        try:
            value = Decimal(record_value)

            if not value.is_finite():
                raise InvalidOperation

        except (InvalidOperation, ValueError) as error:
            raise ValueError(
                f"[{indicator}] Valor numérico inválido: "
                f"{record_value}"
            ) from error

        validated_records.append(record)

    if not validated_records:
        logger.warning(
            "[%s] A API retornou uma lista vazia.",
            indicator,
        )

    return validated_records


def create_bcb_resource(series_config: dict):
    """Cria um recurso dlt a partir da configuração de uma série."""

    table_name = series_config["table"]
    series_code = series_config["code"]
    indicator = series_config["indicator"]
    initial_date = series_config["initial_date"]

    @dlt.resource(
        name=table_name,
        primary_key="data",
        write_disposition="merge",
    )
    def resource():
        start_date = get_start_date(table_name, initial_date)
        end_date = date.today()

        logger.info(
            "[%s] Iniciando extração de %s até %s.",
            indicator,
            start_date.strftime("%d/%m/%Y"),
            end_date.strftime("%d/%m/%Y"),
        )

        base_url = (
            "https://api.bcb.gov.br/dados/serie/"
            f"bcdata.sgs.{series_code}/dados"
        )

        params = urlencode({
            "formato": "json",
            "dataInicial": start_date.strftime("%d/%m/%Y"),
            "dataFinal": end_date.strftime("%d/%m/%Y"),
        })

        records = fetch_bcb_records(
            f"{base_url}?{params}",
            indicator,
        )

        records = validate_records(records, indicator)

        for record in records:
            yield {
                "data": record["data"],
                "valor": record["valor"],
                "codigo_serie": series_code,
                "indicador": indicator,
            }

        logger.info(
            "[%s] Extração finalizada. Registros processados: %s.",
            indicator,
            len(records),
        )

    return resource


def run_pipeline():
    """Executa a ingestão das séries econômicas no DuckDB."""

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )

    logger.info("Iniciando pipeline de ingestão do Banco Central.")

    pipeline = dlt.pipeline(
        pipeline_name="bcb_sgs_pipeline",
        destination=dlt.destinations.duckdb(str(DATABASE_PATH)),
        dataset_name="bronze",
    )

    resources = [
        create_bcb_resource(config)()
        for config in SERIES
    ]

    load_info = pipeline.run(resources)

    logger.info("Ingestão concluída com sucesso.")
    logger.info("%s", load_info)

    return load_info


if __name__ == "__main__":
    run_pipeline()
