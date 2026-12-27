from pathlib import Path
p=Path(r"C:\Users\sfesg\Desktop\ColabLinuxTerminal\rust\README.md")
s=p.read_text()
needle="The current logical per-file limit is 2 GiB."
replacement="The current logical per-file limit is 2 GiB. Remote uploads also share a separate 2 GiB aggregate temporary-file staging budget across authenticated connections; a new upload is rejected when its reservation would exceed that aggregate ceiling, and capacity is released on commit, abort or disconnect."
if s.count(needle)!=1:
    raise SystemExit(f"expected one per-file limit sentence, got {s.count(needle)}")
p.write_text(s.replace(needle,replacement))
print("documented aggregate upload staging budget")
