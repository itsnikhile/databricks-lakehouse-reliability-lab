from pathlib import Path
from PIL import Image, ImageDraw, ImageFont
W,H=1600,980
BG=(247,249,252); INK=(18,38,63); MUTED=(82,96,114); LINE=(148,163,184)
RED=(255,75,51); TEAL=(10,79,99); ORANGE=(234,88,12); BLUE=(37,99,235); PURPLE=(124,58,237); GREEN=(22,163,74); GOLD=(180,120,0)
FONT='/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf'; BOLD='/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf'
ROOT=Path(__file__).resolve().parents[1]
def f(s,b=False): return ImageFont.truetype(BOLD if b else FONT,s)
def box(d,xy,fill='white',outline=LINE,width=2,r=18): d.rounded_rectangle(xy,radius=r,fill=fill,outline=outline,width=width)
def text(d,x,y,s,size=20,bold=False,fill=INK,anchor='mm',align='center',spacing=6):
    d.multiline_text((x,y),s,font=f(size,bold),fill=fill,anchor=anchor,align=align,spacing=spacing)
def arrow(d,x1,y,x2,col):
    d.line((x1,y,x2,y),fill=col,width=5); d.polygon([(x2,y),(x2-16,y-9),(x2-16,y+9)],fill=col)
def icon(img,name,x,y,size=54):
    p=ROOT/'docs/assets/icons'/f'{name}.png'
    if p.exists():
        im=Image.open(p).convert('RGBA').resize((size,size))
        img.paste(im,(x-size//2,y-size//2),im)
def chip(d,x,y,label,col):
    w=240; d.rounded_rectangle((x-w//2,y-24,x+w//2,y+24),radius=24,fill=col)
    text(d,x,y,label,17,True,'white')
frames=[]
for frame in range(60):
    stage=min(4,frame//12)
    img=Image.new('RGB',(W,H),BG); d=ImageDraw.Draw(img)
    # title
    d.rounded_rectangle((300,26,1300,92),radius=14,fill=RED)
    text(d,820,59,'Databricks Lakehouse Reliability Lab',31,True,'white')
    # tools strip
    box(d,(300,106,1300,168),fill='white',outline=TEAL,width=2,r=14)
    tools=[('databricks','Databricks'),('apachespark','Spark SQL'),('python','Python'),('github','GitHub CI')]
    for i,(name,label) in enumerate(tools):
        x=430+i*245; icon(img,name,x-72,137,42); text(d,x+28,137,label,20,True,INK)
    # left sources
    box(d,(30,26,260,760),fill=(239,246,255),outline=TEAL,width=3)
    d.rounded_rectangle((30,26,260,92),radius=14,fill=TEAL); text(d,145,59,'Data Sources',23,True,'white')
    sources=[('Retail Orders','12,790 rows'),('CDC Updates','1,800 events'),('Bad Rows','490 defects'),('Stale Replays','250 old updates')]
    for i,(t,s) in enumerate(sources):
        y=125+i*155; box(d,(52,y,238,y+125)); text(d,145,y+42,t,20,True); text(d,145,y+82,s,19,False,MUTED)
    # right consumers
    box(d,(1340,26,1570,760),fill=(255,247,237),outline=ORANGE,width=3)
    d.rounded_rectangle((1340,26,1570,92),radius=14,fill=ORANGE); text(d,1455,59,'Consumers',23,True,'white')
    consumers=[('Gold Views','3 created'),('Dashboard','queries ready'),('Genie Eval','30 questions'),('Business Users','revenue, refunds')]
    for i,(t,s) in enumerate(consumers):
        y=125+i*155; box(d,(1362,y,1548,y+125)); text(d,1455,y+42,t,20,True); text(d,1455,y+82,s,19,False,MUTED)
    # platform
    box(d,(300,190,1300,760),fill='white',outline=RED,width=3,r=20)
    text(d,800,225,'Unity Catalog  |  nikhil_lab',22,True,TEAL)
    cards=[
      (330,270,590,560,ORANGE,'1  BRONZE','Raw Delta tables','Orders 12,790\nUpdates 1,800','databricks'),
      (660,270,940,560,BLUE,'2  SILVER','Quality + MERGE','490 quarantined\n1,470 accepted\n330 rejected','apachespark'),
      (1010,270,1270,560,GOLD,'3  GOLD','Metrics + SCD2','Current 12,100\nDaily rows 4,834\nDiff 0','python'),
    ]
    for i,(x1,y1,x2,y2,col,title,sub,body,ic) in enumerate(cards):
        active=stage>=i
        box(d,(x1,y1,x2,y2),fill=(255,255,255),outline=col if active else LINE,width=5 if stage==i else 2,r=22)
        icon(img,ic,(x1+x2)//2,y1+62,64)
        text(d,(x1+x2)//2,y1+125,title,25,True,col if active else MUTED)
        text(d,(x1+x2)//2,y1+165,sub,20,True,INK)
        text(d,(x1+x2)//2,y1+235,body,21,False,MUTED,spacing=10)
    arrow(d,260,415,330,ORANGE if stage>=0 else LINE)
    arrow(d,590,415,660,BLUE if stage>=1 else LINE)
    arrow(d,940,415,1010,GOLD if stage>=2 else LINE)
    arrow(d,1270,415,1340,GREEN if stage>=3 else LINE)
    # pulse
    paths=[(260,330),(590,660),(940,1010),(1270,1340),(1270,1340)]
    x1,x2=paths[stage]; x=x1+(x2-x1)*((frame%12)/11)
    d.ellipse((x-12,403,x+12,427),fill=RED,outline='white',width=3)
    # medallion strip
    chip(d,470,650,'BRONZE  2 tables',ORANGE); chip(d,800,650,'SILVER  7 objects',BLUE); chip(d,1130,650,'GOLD  5 objects',GOLD)
    text(d,800,715,'Liquid clustering: order_date + region',20,True,TEAL)
    # bottom
    d.rounded_rectangle((300,782,1300,838),radius=12,fill=TEAL)
    captions=['Raw CDC lands in bronze, defects kept.','Bad rows quarantined. Stale updates rejected.','Gold metrics reconcile to silver, diff 0.','Views ready. Genie questions prepared.','Checked lakehouse truth, ready to consume.']
    text(d,800,810,captions[stage],22,True,'white')
    box(d,(300,852,790,940)); text(d,545,896,'Governance\nUnity Catalog',20,True)
    box(d,(810,852,1300,940)); text(d,1055,896,'Open Storage\nDelta Lake + Serverless',20,True)
    box(d,(30,782,260,940),fill=INK,outline=INK); text(d,145,861,f'Step {stage+1} of 5\nSynthetic data',21,True,'white',spacing=12)
    box(d,(1340,782,1570,940),fill=INK,outline=INK); text(d,1455,861,'Revenue\n3,250,865.10',21,True,'white',spacing=12)
    frames.append(img)
out=ROOT/'docs/assets/architecture-v3.gif'; png=ROOT/'docs/assets/architecture-v3.png'
frames[-1].save(png,optimize=True)
frames[0].save(out,save_all=True,append_images=frames[1:],duration=120,loop=0,optimize=True)
print(out,out.stat().st_size); print(png,png.stat().st_size)
