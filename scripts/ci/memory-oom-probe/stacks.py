"""Print the threads of .NET crash reports (*.crashreport.json) compactly: a frame is its managed method,
or its native symbol, or module+offset (resolvable later against the runtime's symbols).

usage: python3 stacks.py <crashreport.json>... [--frames N]
"""
import json
import sys


def frame(f):
    if f.get("method_name"):
        return f"{f.get('class_name', '')}.{f['method_name']} [{f.get('filename', '')}+{f.get('il_offset', '')}]"
    name = f.get("unmanaged_name") or ""
    module = f.get("native_module") or f.get("filename") or "?"
    return f"{module}!{name or ''}+{f.get('native_image_offset', f.get('native_offset', '?'))}"


def main(argv):
    frames = 30
    if "--frames" in argv:
        i = argv.index("--frames")
        frames = int(argv[i + 1])
        argv = argv[:i] + argv[i + 2:]
    for path in argv:
        with open(path) as fp:
            report = json.load(fp)
        payload = report.get("payload", report)
        print(f"== {path}")
        for t in payload.get("threads", []):
            stack = t.get("stack_frames", [])
            managed = any(f.get("method_name") for f in stack)
            aborting = any("abort" in (f.get("unmanaged_name") or "").lower() or "FailFast" in (f.get("method_name") or "")
                           or "HandleFatalError" in (f.get("unmanaged_name") or "") for f in stack)
            if not (managed or aborting):
                continue
            print(f"-- thread {t.get('native_thread_id')}{' (aborting)' if aborting else ''}")
            for f in stack[:frames]:
                print("   " + frame(f))


if __name__ == "__main__":
    main(sys.argv[1:])
