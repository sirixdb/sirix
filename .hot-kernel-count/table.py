import sys,re
def load(d,n,w):
    al={};st={}
    for l in open(f'{d}/n{n}-w{w}.out'):
        if l.startswith('ALLOC'):
            _,i,b,name=l.rstrip('\n').split(' ',3); al[int(i)]=(name,float(b))
    for l in open(f'{d}/n{n}-w{w}.err',errors='replace'):
        m=re.search(r'STEPS (\d+) (\d+)',l)
        if m: st[int(m[1])]=int(m[2])
    base=st.get(0,0)
    return {al[i][0]:(al[i][1],round((st.get(i,0)-base)/32)) for i in al}
d=sys.argv[1]; ns=[2,8,9,16,32]; ws=[int(x) for x in sys.argv[2].split(',')] if len(sys.argv)>2 else [32,16]
data={(n,w):load(d,n,w) for n in ns for w in ws}
names=list(data[(2,ws[0])])
for w in ws:
    print(f'\nMaxVectorSize={w}: instructions per call [bytes per call]\n'+f'{"arm":28}'+''.join(f'{n:>14}' for n in ns))
    for k in names:
        print(f'{k:28}'+''.join(f'{data[(n,w)][k][1]:>8}{"["+format(data[(n,w)][k][0],".0f")+"]" if k in data[(n,w)] else "":>6}' for n in ns))
