import json,sys,re
S=json.load(open('val2/sample.json')); g,a,b=sys.argv[1],int(sys.argv[2]),int(sys.argv[3])
R={}
for l in open('val2/ncbi.jsonl'): r=json.loads(l); R[r['accession']]=r
SKIP=re.compile(r'^(biosample.?model|biosamplemodel|ena.*(checklist|first|last|public|update|status)|ena-.*|insdc.*|sra.?accession|bio.?project.*|project.?(name|accession)|assembly.*|sequencing.*|binning.*|completeness.*|contamination.*|number of.*|num_.*|16s.*|trnas?|mag.?coverage.*|metagenomic.?source.?acc.*|external.?id|submitter.?id|broker.*|lab.?host|collected.?by|identified.?by|collector.*|sample.?accession.*|sample.?derived.*|derived.?from|taxonom.*|reference.*|ref_biomaterial|alias|investigation.?type|collection.?device|.*software.*|.*depth.of.cov.*|serovar|serotype|sub.?species|strain|isolate.?name.?alias|genotype|mlst.*|culture.?collection|biomaterial.?provider|sample.?name|lat.?lon|lat|lon|geographic location \(l.*|latitude.*|longitude.*|ph|temp.*|elev.*|altitude|depth|biotic.*|rel_to.*|trophic.*|propagation|isol_growth.*|num.*|pathotype|pathovar|estimated.?size|gc.*|genome.*(size|quality).*|quality.*|feature.pred.*|tax.*|marker.*|wga.*|sort.*|seq_.*|lib_.*|nucl.*|virus.*|receipt date|public.*|passage.*|type.?material|ploidy|extrachrom.*|sop|.*accession.*|compl.*|contam.*|sixteen.*|x_16s.*|env_package.id|collection.?method|samp_.*(size|device|store|proc|mat_process).*|sample.volume.*|size.frac.*)$',re.I)
for i,acc in enumerate(S[g][a-1:b],a):
    r=R[acc]; ai=r['assembly_info']; bs=ai.get('biosample') or {}; d=bs.get('description') or {}
    seen=set(); o=[]
    def put(n,v):
        v=str(v or '').strip(); k=v.lower()
        if not v or k in seen or k in('missing','not applicable','not collected','not provided','unknown','na','n/a','none','not available','not determined','-'): return
        seen.add(k); o.append(f'{n}={v[:200]}')
    put('T',d.get('title')); put('D',d.get('comment'))
    if not (bs.get('package') or '').startswith(('Microbe','Generic')): put('P',bs.get('package'))
    for t in bs.get('attributes') or []:
        if not SKIP.match(t.get('name','')): put(t['name'],t.get('value'))
    w=[x for x in (ai.get('genome_notes') or []) if 'metag' in x or 'single' in x or 'mixed' in x]+[x for x in (ai.get('atypical') or {}).get('warnings',[]) if 'metag' in x or 'single' in x or 'mixed' in x]
    if w: put('NOTE',','.join(w))
    print(f"{g}{i}|{r['organism']['organism_name']}|"+'|'.join(o))
