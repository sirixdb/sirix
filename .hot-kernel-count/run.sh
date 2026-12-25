#!/bin/bash
# run.sh <classpath> <outdir> <only>: instructions and bytes per call, entries 2 8 9 16 32, vectors of 32 and 16 bytes
export D=$(cd "$(dirname "$0")" && pwd) CP=$1 O=$2 ONLY=$3 JAVA_TOOL_OPTIONS= _JAVA_OPTIONS=; mkdir -p $O
one(){ n=$1; w=$2; "$D/stepcount" java -Dlogback.configurationFile=/nonexistent -XX:+UseSerialGC -Xmx256m -Xbatch -XX:-UsePerfData -XX:MaxVectorSize=$w $XFLAGS --enable-preview --enable-native-access=ALL-UNNAMED --add-modules jdk.incubator.vector \
 -cp "$CP" io.sirix.benchmark.KernelCount $n steps "$ONLY" > $O/n$n-w$w.out 2> $O/n$n-w$w.err; echo "n=$n w=$w exit $? $(grep -c ^STEPS $O/n$n-w$w.err)"; }
export -f one
for w in ${WIDTHS:-32 16}; do for n in 2 8 9 16 32; do echo $n $w; done; done | xargs -P ${JOBS:-4} -L1 bash -c 'one $0 $1'
