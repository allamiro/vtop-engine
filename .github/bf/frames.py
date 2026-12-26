# In gdb: where the stack went when it ran out. Bytes per frame, outermost first.
import gdb
f = gdb.newest_frame(); rows = []
while f is not None and f.is_valid():
    sp = int(f.read_register('rsp')); older = None
    try: older = f.older()
    except gdb.error as e: print('unwind stopped:', e)
    size = int(older.read_register('rsp')) - sp if older is not None else 0
    rows.append((size, f.name() or '?')); f = older
total = sum(s for s, _ in rows)
print('FRAMES total %d KiB in %d frames; those of 4 KiB and more, outermost first:' % (total // 1024, len(rows)))
for s, n in reversed(rows):
    if s >= 4096: print('FRAME %7.1f KiB  %s' % (s / 1024, n[:170]))
print('FRAMES innermost:', ' <- '.join(n[:70] for _, n in rows[:6]))
