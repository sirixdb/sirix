"""Pages of the histories by size and commit, and what each form makes of them: fragment_sizes.py <forms dir>..."""
import csv, os, sys
from collections import defaultdict
C=(128,256,512,1024,2048,4096,8192,16384,1<<30)
for d in sys.argv[1:]:
    T=len([f for f in os.listdir(d) if f.startswith('plain.')]); s=defaultdict(lambda:[0]*13)
    for t in range(T):
        for r in csv.reader(open(f'{d}/pages.{t}.csv')):
            r=list(map(int,r)); k=(r[1]>1,next(c for c in C if r[6]<c)); v=s[k]
            v[0]+=1; v[1]+=r[3]
            for i,x in enumerate(r[6:15]): v[2+i]+=x
    print('==',d.split('/')[-1],'| pages records plain page-t resource path simple packed packed+path packed+res entries')
    for later in (False,True):
        a=[0]*13
        for k in sorted(s):
            if k[0]==later:
                if later: print('   <%-10d'%k[1],*s[k][:11],sep='\t')
                a=[x+y for x,y in zip(a,s[k])]
        print('  ','ALL later' if later else 'ALL load ',*a[:11],sep='\t')
