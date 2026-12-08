"""Async CSV extraction and merge joining with pygrametl multiprocessing warehouse.

Uses AsyncCSVSource's built-in prefetching and the ORIGINAL
SlowlyChangingDimension, not PostgreSQLOptimizedSCD.
"""

import asyncio
import os
from pathlib import Path

import psycopg
import pygrametl
from dotenv import load_dotenv

from pygrametl import ConnectionWrapper
from pygrametl.datasources import AsyncCSVSource, AsyncMergeJoiningSource
from pygrametl.parallel import getsharedsequencefactory, shareconnectionwrapper
from pygrametl.tables import (
    BulkFactTable,
    CachedDimension,
    DecoupledDimension,
    DecoupledFactTable,
    DimensionPartitioner,
    SlowlyChangingDimension,
)

from helpers.helpers import datehandling, extractdomaininfo, extractserverinfo
from helpers.params import get_int

load_dotenv()

BASE = Path(__file__).resolve().parent.parent
BATCHSIZE = get_int("ETL_BATCHSIZE", 500)
QUEUESIZE = get_int("ETL_QUEUESIZE", 10)
BULKSIZE = get_int("ETL_BULKSIZE", 250000)
FETCHSIZE = get_int("ETL_FETCHSIZE", 5000)


def get_prefetch():
    """Number of prefetched CSV batches per source (default: 2)."""
    raw = os.getenv("PREFETCH", "2")
    try:
        prefetch = int(raw)
    except ValueError as exc:
        raise ValueError(f"PREFETCH must be an integer, got {raw!r}") from exc
    if prefetch < 0:
        raise ValueError("PREFETCH must be non-negative")

    # AsyncCSVSource needs a positive prefetch depth.
    return max(prefetch, 1)


def create_etl():
    """Set up worker processes before creating the asyncio event loop."""
    username = os.getenv("USERNAME")
    dw_database = os.getenv("DW_DATABASE")
    dw_host = os.getenv("DW_HOST", "localhost")
    dw_port = int(os.getenv("DW_PORT", "5432"))

    pgconn = psycopg.connect(
        host=dw_host,
        port=dw_port,
        dbname=dw_database,
        user=username,
    )

    def pgcopybulkloader(name, atts, fieldsep, rowsep, nullval, filename):
        sql = (
            f"COPY {name}({', '.join(atts)}) FROM STDIN "
            f"WITH (FORMAT text, DELIMITER '{fieldsep}', NULL '{nullval}')"
        )
        with open(filename, "rb") as file, pgconn.cursor().copy(sql) as copy:
            for chunk in iter(lambda: file.read(1 << 20), b""):
                copy.write(chunk)

    shrdconn = shareconnectionwrapper(
        ConnectionWrapper(pgconn), 10, (pgcopybulkloader,)
    )
    shrdconn.execute("SET search_path TO pygrametlexa")

    idfactory = getsharedsequencefactory(0)

    def page_dimensions():
        for _ in range(2):
            yield DecoupledDimension(
                SlowlyChangingDimension(
                    name="page",
                    key="pageid",
                    attributes=[
                        "url", "size", "domain", "topleveldomain",
                        "serverversion", "server", "validfrom", "validto",
                        "version",
                    ],
                    lookupatts=["url"],
                    versionatt="version",
                    fromatt="validfrom",
                    toatt="validto",
                    srcdateatt="lastmoddate",
                    cachesize=-1,
                    prefill=True,
                    idfinder=idfactory(),
                    targetconnection=shrdconn.copy(),
                ),
                batchsize=BATCHSIZE,
                queuesize=QUEUESIZE,
            )

    pagedim = DimensionPartitioner(list(page_dimensions()))

    testdim = CachedDimension(
        name="test",
        key="testid",
        attributes=["testname", "testauthor"],
        lookupatts=["testname"],
        prefill=True,
        defaultidvalue=-1,
        targetconnection=shrdconn.copy(),
    )

    datedim = CachedDimension(
        name="date",
        key="dateid",
        attributes=["date", "day", "month", "year", "week", "weekyear"],
        lookupatts=["date"],
        rowexpander=datehandling,
        prefill=True,
        targetconnection=shrdconn.copy(),
    )

    facttbl = DecoupledFactTable(
        BulkFactTable(
            name="testresults",
            keyrefs=["pageid", "testid", "dateid"],
            measures=["errors"],
            bulksize=BULKSIZE,
            bulkloader=shrdconn.copy().pgcopybulkloader,
            usefilename=True,
        ),
        batchsize=BATCHSIZE,
        queuesize=QUEUESIZE,
        consumes=pagedim.parts,
        returnvalues=False,
    )

    return shrdconn, pagedim, datedim, testdim, facttbl


async def run_etl(shrdconn, pagedim, datedim, testdim, facttbl):
    try:
        prefetch = get_prefetch()
        downloadlog = AsyncCSVSource(
            BASE / "DownloadLog.csv",
            delimiter="\t",
            fetchsize=FETCHSIZE,
            prefetch=prefetch,
        )

        testresults = AsyncCSVSource(
            BASE / "TestResults.csv",
            delimiter="\t",
            fetchsize=FETCHSIZE,
            prefetch=prefetch,
        )

        joined = AsyncMergeJoiningSource(
            downloadlog, "localfile", testresults, "localfile"
        )

        async for row in joined:
            extractdomaininfo(row)
            extractserverinfo(row)
            row["size"] = pygrametl.getint(row["size"])

            fact = {"errors": row["errors"]}
            fact["pageid"] = pagedim.scdensure(row)
            fact["dateid"] = datedim.ensure(row, {"date": "downloaddate"})
            fact["testid"] = testdim.lookup(row, {"testname": "test"})
            facttbl.insert(fact)

        # Ask pygrametl to flush registered table buffers and commit.
        shrdconn.commit()

        # These are Decoupled workers, not database connections: they expose
        # shutdowndecoupled(), not close(). Finish the downstream consumer
        # before the page-dimension workers whose FutureResults it consumes.
        facttbl.shutdowndecoupled()
        for dimension in pagedim.parts:
            dimension.shutdowndecoupled()

    finally:
        shrdconn.close()


def main():
    etl = create_etl()
    asyncio.run(run_etl(*etl))


if __name__ == "__main__":
    main()
