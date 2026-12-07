"""Prepare a ceiling probe without modifying any prior launcher or result."""
from pathlib import Path
import hashlib
import json

here=Path(__file__).resolve().parent
source=here.parent/'spi-plan-matched-launch-preparation'
for name in ('deploy.py','collect.py','run.py','test_preparation.py'):
    text=(source/name).read_text()
    text=text.replace('spiplan-kafka85k-1','capacity110k-default-1')
    text=text.replace('spiplan-kafka85k1','capacity110k-default1')
    if name=='deploy.py':
        text=text.replace('125*1024**3','150*1024**3')
        text=text.replace('spi-plan-matched-deploy-1','capacity110k-default-deploy-1')
        text=text.replace('incoming-spiplan-kafka1','incoming-capacity110k-default1')
        text=text.replace("'--rate','85k'", "'--rate','110k'")
        text=text.replace("'--append-plan-variant','cached'", "'--append-plan-variant','default'")
    if name in ('collect.py','test_preparation.py'):
        text=text.replace("'cached'", "'default'")
        text=text.replace('54980f7a3ceab591e9bfd3eda0c040b6fc26bb6e20096237d341192c8272fa3f',
                          '6cb0bce459ca32035f45105e6d974df2574258696088a51307ec5634c2ddc7d3')
    if name=='collect.py':
        text=text.replace('client/85k.yaml','client/110k.yaml')
        text=text.replace('jdk21-85k018-3-', 'capacity110k-default1-')
    if name=='test_preparation.py':
        needle="            (p/'append-plan-variant.txt').write_text('default')"
        assert needle in text
        text=text.replace(needle, """            # Synthetic contract fixture; rate data remains historical and is
            # never published as a measured 110k result.
            for workload in p.rglob('*.workload.yaml'):
                workload.write_bytes((BASE/'spi-plan-matched-deployment/client/110k.yaml').read_bytes())
"""+needle)
    target=here/name
    assert not target.exists()
    target.write_text(text)
(here/'source-hashes.json').write_text(json.dumps({name:hashlib.sha256((here/name).read_bytes()).hexdigest()
    for name in ('deploy.py','collect.py')},indent=2)+'\n')
