import sqlite3
con = sqlite3.connect("/tmp/scan.db")
con.text_factory = bytes
tables = [r[0].decode() for r in con.execute("select name from sqlite_master where type='table' and name not like 'sqlite_%'")]
for t in tables:
    cols = [r[1].decode() for r in con.execute(f'pragma table_info("{t}")') if r[2].decode().upper() in ("TEXT", "VARCHAR", "")]
    for c in cols:
        bad = nul = 0
        for (v,) in con.execute(f'select "{c}" from "{t}" where typeof("{c}")=\'text\''):
            if b"\x00" in v: nul += 1
            try: v.decode("utf-8")
            except UnicodeDecodeError: bad += 1
        if bad or nul: print(t, c, "invalid_utf8=", bad, "nul=", nul)