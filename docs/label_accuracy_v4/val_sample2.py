import csv,random,json,hashlib,sys,re
csv.field_size_limit(10**9)
R=random.Random(20261226); T=sys.argv[1]
W=['Host','Isolation Source','Sample Type','Isolation Site','Environment (Broad Scale)','Environment (Local Scale)','Environment Medium','Host Disease']
bad={'','missing','not applicable','not collected','not provided','unknown','na','n/a','none','absent','not available','not determined'}
acc=[];combo={};dis=[]
for r in csv.DictReader(open(T,encoding='utf-8',newline='')):
    a=r['Assembly Accession']; acc.append(a)
    k=tuple(r[c].strip().lower() for c in W)
    h=hashlib.md5('\t'.join(k).encode()).digest()[:10]
    if any(x not in bad for x in k):
        n,b=combo.get(h,(0,None)); n+=1
        if R.random()<1/n: b=a
        combo[h]=(n,b)
    if r['Host Disease'].strip().lower() not in bad: dis.append(a)
OLD=json.load(open('val/sample.json')); OLD=set(OLD['A']+OLD['B']+OLD['C']); acc=[a for a in acc if a not in OLD]; dis=[a for a in dis if a not in OLD]; combo={k:v for k,v in combo.items() if v[1] not in OLD}
A=R.sample(acc,300); B=[combo[k][1] for k in R.sample(sorted(combo),100)]; C=R.sample(dis,60)
json.dump({'A':A,'B':B,'C':C,'n':[len(acc),len(combo),len(dis)]},open('val2/sample.json','w')); print(len(acc),len(combo),len(dis),len(set(A)&set(B)),len(set(A)&set(C)))
