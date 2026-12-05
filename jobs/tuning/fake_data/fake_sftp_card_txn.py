"""
fake_sftp_card_txn.py — a big fake card_txn CSV file on the SFTP server, in the perf folder /home/dungnn/perf
(NOT /home/dungnn/card, so the real bronze job never sees it). Same header and value format as the real
card_txn_<yyyymmdd>.csv files (TC-2).

Run (inside spark-client-dungafk; plain Python, no Spark):
    python3 /home/spark/jobs/tuning/fake_data/fake_sftp_card_txn.py [--rows 2000000] [--cob-dt 2026-10-01]
    python3 /home/spark/jobs/tuning/fake_data/fake_sftp_card_txn.py --list

The file is generated in memory blocks and streamed to the server (pipelined writes); ~157 bytes per row
(2M rows ≈ 315 MB). Values are deterministic (random.Random(seed)).
"""
import argparse
import os
import random
import sys
import time
from datetime import timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))  # jobs/
from common.parsers import parse_date  # noqa: E402
from common.sftp import Sftp  # noqa: E402
from tuning.perf_common import PERF_START, SFTP_PERF_DIR  # noqa: E402

HEADER = ("txn_id,batch_date,txn_timestamp,card_id,txn_type,channel,mcc_code,merchant_name,merchant_city,amount,"
          "currency,settlement_amount_vnd,napas_rrn,txn_status\n")
TYPES = ["PURCHASE"] * 8 + ["REFUND", "CASH_ADVANCE"]
CHANNELS = ["POS", "ECOM", "NAPAS_SWITCH", "ATM"]
MERCHANTS = [("5411", "SHOPEE VIETNAM"), ("5814", "AEON MALL BINH TAN"), ("5812", "HIGHLANDS COFFEE"),
             ("4121", "GRAB VIETNAM"), ("5311", "VINMART"), ("4900", "EVN HCMC"), ("5732", "THE GIOI DI DONG")]
CITIES = ["Ho Chi Minh", "Ha Noi", "Da Nang", "Can Tho", "Hai Phong", "Tokyo", "Singapore"]
STATUSES = ["APPROVED", "SETTLED", "SETTLED", "SETTLED", "DECLINED"]
BLOCK_ROWS = 50_000


def rows(cob_dt, count: int, seed: int):
    rnd = random.Random(seed)
    day = cob_dt.strftime("%Y%m%d")
    for i in range(count):
        ts = cob_dt.isoformat() + " " + str(timedelta(seconds=rnd.randrange(86400))).zfill(8)
        mcc, merchant = rnd.choice(MERCHANTS)
        amount = rnd.randrange(10, 50000) * 1000.0
        currency = "USD" if rnd.random() < 0.05 else "VND"
        settle = amount * 25000 if currency == "USD" else amount
        yield (f"TXN{day}{i:011d},{cob_dt},{ts},CRD{rnd.randrange(1, 500000):09d},{rnd.choice(TYPES)},"
               f"{rnd.choice(CHANNELS)},{mcc},{merchant},{rnd.choice(CITIES)},{amount},{currency},{settle},"
               f"{rnd.getrandbits(48):012X},{rnd.choice(STATUSES)}\n")


def main() -> int:
    parser = argparse.ArgumentParser(description="Big fake card_txn CSV on the SFTP perf folder (tuning TC-2)")
    parser.add_argument("--rows", type=int, default=2_000_000)
    parser.add_argument("--cob-dt", type=parse_date, default=PERF_START)
    parser.add_argument("--list", action="store_true", help="only list the files of the perf folder")
    args = parser.parse_args()

    with Sftp().connect() as (_, sftp):
        try:
            sftp.stat(SFTP_PERF_DIR)
        except IOError:
            sftp.mkdir(SFTP_PERF_DIR)
        if not args.list:
            path = f"{SFTP_PERF_DIR}/card_txn_{args.cob_dt.strftime('%Y%m%d')}.csv"
            start = time.perf_counter()
            with sftp.open(path, "wb") as f:
                f.set_pipelined(True)
                f.write(HEADER.encode())
                block = []
                for line in rows(args.cob_dt, args.rows, seed=args.cob_dt.toordinal()):
                    block.append(line)
                    if len(block) == BLOCK_ROWS:
                        f.write("".join(block).encode())
                        block = []
                if block:
                    f.write("".join(block).encode())
            print(f"wrote {path}: {args.rows:,} rows in {time.perf_counter() - start:.1f} s")
        for a in sorted(sftp.listdir_attr(SFTP_PERF_DIR), key=lambda a: a.filename):
            print(f"  {SFTP_PERF_DIR}/{a.filename}  {a.st_size / 1024 / 1024:.1f} MB")
    return 0


if __name__ == "__main__":
    sys.exit(main())
