"""PROTOTYPE, throwaway: per variant, the time in the typer, in the proofs that a lookup belongs to the model, and the
slowest definitions, from the profiler traces the compilation wrote."""
import collections, json, pathlib, sys

def spans(path):
    events = []
    for line in open(path):
        line = line.strip().lstrip(",")
        if line.startswith('{"traceEvents":['):
            line = line[len('{"traceEvents":['):]
        if line.endswith("]}"):
            line = line[:-2]
        try:
            events.append(json.loads(line))
        except ValueError:
            pass
    stack, result = [], []
    for event in events:
        if event.get("cat") == "run":
            continue
        if event.get("ph") == "B":
            stack.append(event)
        elif event.get("ph") == "E" and stack:
            begin = stack.pop()
            nested = any(frame.get("cat") == "implicit" for frame in stack)
            result.append((begin.get("cat"), begin.get("name"), (event["ts"] - begin["ts"]) / 1e6, nested))
    return result

order = ["real", "builder", "cheap-looks", "nominal"]
print(f"{'variant':12} {'typer':>8} {'proofs':>8} {'count':>6} {'per proof':>10}   slowest definitions")
for variant in order:
    path = pathlib.Path(sys.argv[1]) / f"{variant}.json"
    if not path.exists():
        print(f"{variant:12} missing")
        continue
    result = spans(path)
    typer = sum(seconds for category, name, seconds, _ in result if category == "phase" and name == "typer")
    proofs = [seconds for category, name, seconds, nested in result if category == "implicit" and "Looks" in name and not nested]
    definitions = collections.defaultdict(float)
    for category, name, seconds, _ in result:
        if category == "typecheck" and name.startswith(("method ", "value ")) and "$anonfun" not in name:
            definitions[name] = max(definitions[name], seconds)
    slowest = ", ".join(f"{name.split(' ')[1]} {seconds:.1f}s" for name, seconds in sorted(definitions.items(), key=lambda item: -item[1])[:4])
    per = sum(proofs) / len(proofs) * 1000 if proofs else 0
    print(f"{variant:12} {typer:7.1f}s {sum(proofs):7.1f}s {len(proofs):6} {per:8.0f}ms   {slowest}")
