# runs the version 4 rules on the genomes of one sample; writes to no database
# usage: zstd -dc cmp/live_v3.tsv.zst | ... val_v4rows.py /a/val2
import sys,json,os
sys.path.insert(0,'/w'); os.chdir('/w')
from app import normalize_managed_metadata_row as N, SPECIES_TSV_COLUMNS as TSV
from submitted_record import RecordStore,rebuild_row
D=sys.argv[1]; J=json.load(open(D+'/sample.json')); want={a.encode() for g in 'ABC' for a in J[g]}
S=RecordStore('/a/cmp/records_v4.sqlite'); new={}; old={}
for b in sys.stdin.buffer:
    if b.split(b'\t',1)[0] not in want: continue
    a,rule,j=b.decode().rstrip('\n').split('\t'); d=json.loads(j.replace('\\\\','\\')); old[a]=dict(d)
    n,_=N(rebuild_row(d,S.get([a]).get(a),assembly_columns=TSV),force_standardization=True); new[a]=n
json.dump(new,open(D+'/fetchm.json','w'),default=str); json.dump(old,open(D+'/fetchm_v3.json','w'),default=str); print(len(new),len(old),len(want))
