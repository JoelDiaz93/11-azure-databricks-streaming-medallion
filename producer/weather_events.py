import json,os,random,time
from azure.eventhub import EventData,EventHubProducerClient
conn=os.environ['EVENTHUB_CONNECTION_STRING']; name=os.getenv('EVENTHUB_NAME','eh-streaming')
if 'EntityPath=' not in conn: conn=conn.rstrip(';')+f';EntityPath={name}'
def event(): return {'temperature':random.randint(15,40),'humidity':random.randint(30,90),'windSpeed':random.randint(0,30),'windDirection':random.choice(['N','S','E','W','NW','SE']),'precipitation':random.randint(0,10),'conditions':random.choice(['Clear','Partly Cloudy','Rain'])}
with EventHubProducerClient.from_connection_string(conn) as producer:
 while True:
  b=producer.create_batch(); d=event(); b.add(EventData(json.dumps(d))); producer.send_batch(b); print(d); time.sleep(5)
