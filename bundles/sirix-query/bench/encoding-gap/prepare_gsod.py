import csv,glob,json,gzip,re,os
D=os.path.dirname(os.path.dirname(os.path.abspath(__file__)))+'/data/'
num={'LATITUDE','LONGITUDE','ELEVATION','TEMP','DEWP','SLP','STP','VISIB','WDSP','MXSPD','GUST','MAX','MIN','PRCP','SNDP'}
cnt={k+'_ATTRIBUTES' for k in ('TEMP','DEWP','SLP','STP','VISIB','WDSP')}
ok=re.compile(r'-?(0|[1-9]\d*)(\.\d+)?$')
n=bad=0
with open(D+'gsod/gsod.ndjson','w') as o:
  for f in sorted(glob.glob(D+'gsod/csv/*.csv')):
    for r in csv.DictReader(open(f,newline='')):
      out=[]
      for k,v in r.items():
        s=v.strip()
        if k in num or k in cnt:
          if s.startswith('.'): s='0'+s
          if s.startswith('-.'): s='-0'+s[1:]
          if ok.match(s): out.append(f'"{k}":{s}'); continue
          if s: bad+=1
          out.append(f'"{k}":null'); continue
        out.append(f'"{k}":{json.dumps(s)}')
      o.write('{'+','.join(out)+'}\n'); n+=1
print(n,bad)
