import importlib.util,sys,math,collections,csv,json
sys.argv=['x']; s=importlib.util.spec_from_file_location('v','scripts/val_diff2.py'); v=importlib.util.module_from_spec(s); s.loader.exec_module(v)
J={}
for l in open('val2/judged.txt'):
    if l[0]=='#' or not l.strip(): continue
    f,ids,k,why=l.strip().split(' ',3)
    for i in ids.split(','): assert (i,f) not in J,(i,f); J[i,f]=(k,why)
def wil(k,n):
    if not n: return (0,0)
    z=1.96;p=k/n;d=1+z*z/n;c=(p+z*z/2/n)/d;h=z*math.sqrt(p*(1-p)/n+z*z/4/n/n)/d; return 100*(c-h),100*(c+h)
B=v.load(); rows=[]; used=set(); T=collections.defaultdict(collections.Counter)
for i,b in B.items():
    o,r=v.system(i)
    for f,m in b.items():
        g=o[f]; same=g==m; k,why=('=','') if same else J.pop((i,f))
        lab=bool(g); T[i[0],f]['n']+=1; T[i[0],f]['same']+=same; T[i[0],f]['lab']+=lab
        if lab: T[i[0],f][{'=':'ok','R':'ok','P':'ok','G':'gen','W':'wrong','B':'??'}[k]]+=1; T[i[0],f]['P']+=k=='P'
        if not lab and k=='B': T[i[0],f]['blank']+=1
        if not same: rows.append([i,v.S[i[0]][int(i[1:])-1],f,m,g,{'R':'FetchM right','P':'both possible','G':'too general','W':'FetchM wrong','B':'blank although stated'}[k],why])
assert not J,J
for g in 'ABC':
    for f in v.COL:
        t=T.get((g,f)); 
        if not t: continue
        L=t['lab']; st=L+t['blank']; assert t['ok']+t['gen']+t['wrong']==L
        a,b=wil(t['ok'],L); c,d=wil(L-t['wrong'],L); e,h=wil(t['ok'],st)
        print(f"{g} {f:9} agree {t['same']}/{t['n']} | labels {L} | right {t['ok']} = {100*t['ok']/L:.1f}% ({a:.1f}-{b:.1f}) | general {t['gen']} wrong {t['wrong']} | not wrong {100*(L-t['wrong'])/L:.1f}% ({c:.1f}-{d:.1f}) | strict {100*(t['ok']-t['P'])/L:.1f}% | stated {st} found right {100*t['ok']/st:.1f}% ({e:.1f}-{h:.1f}) blank {t['blank']}")
w=csv.writer(open('val2/differences.csv','w',newline='')); w.writerow(['record','assembly','field','reader','FetchM','judgement','reason']); w.writerows(rows); print(len(rows))
