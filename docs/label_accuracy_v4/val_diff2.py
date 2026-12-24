import json,sys,ast,re,collections
S=json.load(open('val2/sample.json')); import os; F=json.load(open(os.environ.get('LABELS','val2/fetchm.json')))
src=open('wt_map/fetchm_webapp/source_category.py').read()
sys.path.insert(0,'wt_map/fetchm_webapp')
SRC={'hs':'human material (clinical status not stated)','hc':'human clinical material','hn':'human non-clinical material','ac':'animal clinical material','aa':'animal-associated material','pl':'plant-associated material','ot':'alga/fungus/protist-associated material','cl':'clinical/host-associated material','marine':'marine/coastal environment','fresh':'freshwater/inland water','ground':'groundwater/subsurface','soil':'soil/terrestrial environment','geo':'geothermal/geologic environment','sed':'sediment (setting not stated)','water':'water (type not stated)','waste':'wastewater/organic waste','eng':'bioreactor/engineered system','built':'built environment','env':'environmental material','NS:':'','lab':'laboratory environment','hf':'healthcare facility','hcf':'healthcare facility'}
FOOD=['food/food product','poultry meat/product','turkey meat/product','pork/meat product','beef/meat product','meat product','seafood/aquatic food product','dairy food','egg product','plant/produce food product','fermented food/beverage']
def cat(c):
    if c=='NS:': return ''
    if c=='cl': return 'Host type not stated'
    if c=='lab': return 'Laboratory'
    if c=='hf': return 'Human'
    if c=='hcf': return 'Healthcare environment'
    if c in('hs','hc','hn'): return 'Human'
    if c in('ac','aa'): return 'Animal'
    if c=='pl': return 'Plant'
    if c=='ot': return 'Other host (alga, fungus, protist)'
    if c in FOOD: return 'Food'
    if c.startswith('animal or'): return 'Animal or animal food (not stated)'
    if c in('food processing environment','animal feed','agricultural environment'): return 'Farm and food production'
    if c.startswith('healthcare'): return 'Healthcare environment'
    if c in('marine','fresh','ground','soil','geo','sed','water','air'): return 'Natural environment'
    if c in('waste','eng','built'): return 'Wastewater and engineered'
    if c=='env': return 'Environment type not stated'
    if c=='': return ''
    raise SystemExit(c)
NAT={'US':'United States','UK':'United Kingdom'}; HOST={'Hs':'Homo sapiens','Bt':'Bos taurus','Dog':'Canis lupus familiaris'}; G={'I':'isolate genome','M':'metagenome-assembled genome','S':'single-cell genome','E':'enrichment or mixed culture','':''}
COL={'country':'Country','year':'Collection Date','host':'Host_SD','category':'Source_Category_SD','source':'Isolation_Source_SD','sample':'Sample_Type_SD','disease':'Host_Disease_SD','genome':'Genome_Type_SD'}
def clean(v): return '' if str(v).strip().lower() in ('','absent','unknown','missing','not applicable','nan','none','not collected','not provided') else str(v).strip()
def load():
    out={}
    for g in 'AB':
        for l in open(f'val2/{g}_blind.txt'):
            l=l.rstrip('\n'); 
            if not l: continue
            n,co,y,h,c,s,d,t=l.split('|')
            out[g+n]={'country':NAT.get(co,co),'year':y,'host':HOST.get(h,h),'category':cat(c),'source':SRC.get(c,c),'sample':{'feces':'feces/stool'}.get(s,s),'disease':d,'genome':G[t]}
    for p in open('val2/C_blind.txt').read().strip().split(';'):
        n,_,d=p.partition(' '); out['C'+n]={'disease':d.strip()}
    return out
def system(k):
    r=F[S[k[0]][int(k[1:])-1]]; o={f:clean(r[c]) for f,c in COL.items()}
    m=re.search(r'(?:18|19|20)\d\d',o['year']); o['year']=m[0] if m else ''
    return o,r
if __name__=='__main__':
    B=load(); W=sys.argv[1]
    for f in sys.argv[2].split(','):
        n=same=0; dif=[]
        for k,b in B.items():
            if k[0] not in W or f not in b: continue
            s,r=system(k); n+=1
            if s[f]==b[f]: same+=1
            else: dif.append(f"{k}: {b[f] or '-'} >< {s[f] or '-'}")
        print(f'## {f}: {same}/{n} same'); print('\n'.join(dif))
