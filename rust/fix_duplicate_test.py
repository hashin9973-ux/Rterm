from pathlib import Path
p=Path(r"C:\Users\sfesg\Desktop\ColabLinuxTerminal\rust\crates\runtime\src\server.rs")
s=p.read_text()
needle="    #[tokio::test]\n    async fn file_transfers_require_a_dedicated_connection_without_terminal_attachments() {"
positions=[]
start=0
while True:
    i=s.find(needle,start)
    if i<0: break
    positions.append(i)
    start=i+1
if len(positions)!=2:
    raise SystemExit(f"expected exactly two definitions, got {len(positions)}")
module_close=s.rfind("\n}")
if module_close<positions[1]:
    raise SystemExit("second regression is not the final integration-test item")
s=s[:positions[1]]+s[module_close:]
if s.count(needle)!=1:
    raise SystemExit("duplicate function cleanup failed")
p.write_text(s)
print("removed duplicate final integration test; exactly one definition remains")
