"""Record a bounded phase command, including its true exit status and output file."""
import argparse
from pathlib import Path

from regression import Run


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--admit",action="store_true",help="Recheck the frozen volume/device and headroom before a hardware run.")
    parser.add_argument("--timeout",required=True,type=int)
    parser.add_argument("stage",type=Path)
    parser.add_argument("run_id")
    parser.add_argument("argv",nargs=argparse.REMAINDER)
    args=parser.parse_args()
    if not args.argv or not 0<args.timeout<=1200 or Path(args.run_id).name!=args.run_id:
        parser.error("missing command, invalid run identifier, or timeout outside frozen suite limit")
    run=Run(args.stage,args.run_id)
    if args.admit:
        run.admit()
    log=run.call("command",args.argv,args.timeout)
    print(log)
