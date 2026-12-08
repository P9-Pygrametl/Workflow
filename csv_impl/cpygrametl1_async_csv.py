import asyncio
import os
from pathlib import Path

import psycopg
import pygrametl
from dotenv import load_dotenv

from pygrametl import ConnectionWrapper
from pygrametl.datasources import (
    AsyncMergeJoiningSource,
    AsyncCSVSource
)
from pygrametl.tables import (
    BulkFactTable,
    CachedDimension,
    SlowlyChangingDimension,
)

from helpers.helpers import (
    datehandling,
    extractdomaininfo,
    extractserverinfo,
)
from helpers.params import get_int

load_dotenv()

BASE = Path(__file__).resolve().parent.parent
BULKSIZE = get_int("ETL_BULKSIZE", 250000)
FETCHSIZE = get_int("ETL_FETCHSIZE", 5000)


def get_prefetch():
    """Read the number of prefetched batches per asynchronous source."""
    raw = os.getenv("PREFETCH", "2")
    try:
        value = int(raw)
    except ValueError as error:
        raise ValueError(f"PREFETCH must be an integer, got {raw!r}") from error
    if value < 0:
        raise ValueError(f"PREFETCH must be non-negative, got {value}")
    return value


async def create_etl(prefetch=None):
    """Construct the ETL pipeline, optionally prefetching CSV batches.

    If prefetch is omitted, the PREFETCH environment variable is used
    (default: 2).
    """
    if prefetch is None:
        prefetch = get_prefetch()
    if not isinstance(prefetch, int) or prefetch < 0:
        raise ValueError("prefetch must be a non-negative integer")

    # AsyncCSVSource needs a positive prefetch depth.
    prefetch = max(prefetch, 1)

    username = os.getenv("USERNAME")
    dw_database = os.getenv("DW_DATABASE")
    dw_host = os.getenv("DW_HOST", "localhost")
    dw_port_value = os.getenv("DW_PORT", "5432")

    try:
        dw_port = int(dw_port_value)
    except ValueError as error:
        raise ValueError(
            f"DW_PORT must be an integer, got {dw_port_value!r}"
        ) from error

    # Connection to target DW (remains synchronous).
    pgconn = psycopg.connect(
        host=dw_host,
        port=dw_port,
        dbname=dw_database,
        user=username,
    )

    def pgcopybulkloader(name, atts, fieldsep, rowsep, nullval, filehandle):
        sql = (
            f"COPY {name}({', '.join(atts)}) FROM STDIN "
            f"WITH (FORMAT text, DELIMITER '{fieldsep}', NULL '{nullval}')"
        )
        raw = getattr(filehandle, "buffer", filehandle)
        with pgconn.cursor().copy(sql) as copy:
            for chunk in iter(lambda: raw.read(1 << 20), b""):
                copy.write(chunk)

    connection = ConnectionWrapper(pgconn)
    connection.setasdefault()
    connection.execute("SET search_path TO pygrametlexa")

    pagedim = SlowlyChangingDimension(
        name="page",
        key="pageid",
        attributes=[
            "url",
            "size",
            "domain",
            "topleveldomain",
            "serverversion",
            "server",
            "validfrom",
            "validto",
            "version",
        ],
        lookupatts=["url"],
        versionatt="version",
        fromatt="validfrom",
        toatt="validto",
        srcdateatt="lastmoddate",
        cachesize=-1,
        prefill=True,
    )

    testdim = CachedDimension(
        name="test",
        key="testid",
        attributes=["testname", "testauthor"],
        lookupatts=["testname"],
        prefill=True,
        defaultidvalue=-1,
    )

    datedim = CachedDimension(
        name="date",
        key="dateid",
        attributes=["date", "day", "month", "year", "week", "weekyear"],
        lookupatts=["date"],
        rowexpander=datehandling,
        prefill=True,
    )

    facttbl = BulkFactTable(
        name="testresults",
        keyrefs=["pageid", "testid", "dateid"],
        measures=["errors"],
        bulkloader=pgcopybulkloader,
        bulksize=BULKSIZE,
    )

    # A positive prefetch depth buffers that many batches per source.
    prefetch = get_prefetch()
    downloadlog = AsyncCSVSource(open(BASE / "DownloadLog.csv", 'r', 16384),
                        delimiter='\t', fetchsize=FETCHSIZE, prefetch=prefetch)

    testresults = AsyncCSVSource(open(BASE / "TestResults.csv", 'r', 16384),
                        delimiter='\t', fetchsize=FETCHSIZE, prefetch=prefetch)


    inputdata = AsyncMergeJoiningSource(
        downloadlog,
        "localfile",
        testresults,
        "localfile",
    )

    return (
        connection,
        inputdata,
        pagedim,
        datedim,
        testdim,
        facttbl,
    )


async def run_etl(
    connection,
    inputdata,
    pagedim,
    datedim,
    testdim,
    facttbl,
    extract_domain=extractdomaininfo,
    extract_server=extractserverinfo,
    get_int=pygrametl.getint,
):
    try:
        async for row in inputdata:
            extract_domain(row)
            extract_server(row)
            row["size"] = get_int(row["size"])
            row["pageid"] = pagedim.scdensure(row)
            row["dateid"] = datedim.ensure(row, {"date": "downloaddate"})
            row["testid"] = testdim.lookup(row, {"testname": "test"})
            facttbl.insert(row)

        connection.commit()
    finally:
        connection.close()


async def main():
    etl = await create_etl()
    await run_etl(*etl)


if __name__ == "__main__":
    asyncio.run(main())
