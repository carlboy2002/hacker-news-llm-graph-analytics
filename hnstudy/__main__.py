"""Run with python -m hnstudy from the project root."""
import argparse

from .analysis import ROOT, check, evaluation, performance, serialize, tables, validate


def main():
    parser = argparse.ArgumentParser(description="Verify counts and reproduce the results.")
    parser.add_argument("--write", action="store_true", help="Regenerate results/*.csv")
    args = parser.parse_args()
    flow = validate()
    for name, (header, rows) in tables().items():
        path = ROOT / "results" / f"{name}.csv"
        value = serialize(header, rows)
        if args.write:
            path.parent.mkdir(exist_ok=True)
            path.write_bytes(value.encode("utf-8"))
        check(value == path.read_text(encoding="utf-8"), f"Mismatch in {path.name}")
    print(f'{flow["cleaned"]:,} comments per model | 200 human labels per task')
    print("Task     Model    Matches   Accuracy  Macro F1")
    for task, model, n, hits, acc, f1 in performance():
        print(f"{task:8} {model:8} {hits}/{n}   {float(acc):7.1%}   {f1}")
    print("\nStance agreement with the human annotator")
    for task, left, right, level, n, hits, rate in evaluation():
        if task == "stance" and left == "human" and level != "all":
            print(f"{level:8} {right:8} {hits}/{n}  {float(rate):6.1%}")
    print("\nAll four tables match the aggregate inputs.")


if __name__ == "__main__":
    main()
