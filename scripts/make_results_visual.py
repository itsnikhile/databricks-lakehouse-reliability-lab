from pathlib import Path
from PIL import Image, ImageDraw, ImageFont
W,H=1600,1000; BG=(7,17,34); CARD=(13,31,56); INK=(241,245,249); MUT=(148,163,184)
RED=(255,75,51); TEAL=(34,211,238); GREEN=(52,211,153); GOLD=(251,191,36); PUR=(167,139,250); OR=(251,146,60)
F='/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf'; B='/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf'
def f(s,b=False): return ImageFont.truetype(B if b else F,s)
def txt(d,x,y,s,size=20,b=False,col=INK,anchor='mm'): d.multiline_text((x,y),s,font=f(size,b),fill=col,anchor=anchor,align='center',spacing=6)
def card(d,xy,col): d.rounded_rectangle(xy,radius=24,fill=CARD,outline=col,width=3)
root=Path.home()/'workspace/your_files/databricks-measured/repo/databricks-lakehouse-reliability-lab/docs/assets'
frames=[]
for fr in range(48):
    p=min(1,fr/35); img=Image.new('RGB',(W,H),BG); d=ImageDraw.Draw(img)
    txt(d,800,58,'Lakehouse Reliability, Measured',38,True)
    txt(d,800,102,'Databricks Free Edition  |  Unity Catalog nikhil_lab  |  Synthetic retail CDC',20,False,MUT)
    kpis=[('12,790','Bronze orders',OR),('490','Quarantined',RED),('330','Stale rejected',PUR),('12,100','Current orders',TEAL),('0','Reconciliation diff',GREEN),('23.5/30','Genie score',RED)]
    for i,(v,l,c) in enumerate(kpis):
        x=35+i*258; card(d,(x,140,x+238,285),c); txt(d,x+119,195,v,36,True,c); txt(d,x+119,245,l,17,False,MUT)
    # region bars
    card(d,(55,325,785,700),TEAL); txt(d,420,365,'Recognized Revenue by Region',25,True)
    regions=[('East',838684.77,TEAL),('South',824712.35,GREEN),('West',796360.78,GOLD),('Central',791107.20,PUR)]
    for i,(name,val,c) in enumerate(regions):
        y=425+i*62; txt(d,145,y,name,20,True,INK); d.rounded_rectangle((230,y-18,610,y+18),radius=18,fill=(30,41,59))
        w=int(380*(val/838684.77)*p); d.rounded_rectangle((230,y-18,230+w,y+18),radius=18,fill=c)
        txt(d,625,y,f'{val:,.0f}',17,True,c,anchor='lm')
    txt(d,420,665,'Total recognized revenue 3,250,865.10',20,True,GREEN)
    # status donut-ish bars
    card(d,(815,325,1545,700),GOLD); txt(d,1180,365,'Current Orders by Status',25,True)
    statuses=[('Delivered',4703,GREEN),('Refunded',1964,RED),('Placed',1872,TEAL),('Cancelled',1849,OR),('Shipped',1712,PUR)]
    for i,(name,val,c) in enumerate(statuses):
        y=420+i*52; txt(d,950,y,name,19,True); d.rounded_rectangle((1050,y-15,1430,y+15),radius=15,fill=(30,41,59)); w=int(380*(val/4703)*p); d.rounded_rectangle((1050,y-15,1050+w,y+15),radius=15,fill=c); txt(d,1490,y,f'{val:,}',18,True,c)
    # bottom proof strip
    card(d,(55,730,1545,925),RED)
    txt(d,800,775,'Proof checks passed',27,True)
    checks=['SCD2 overlaps 0','Duplicate current IDs 0','Replay rejected 1,800','Gold rows 4,834','Liquid clustering\norder_date + region']
    for i,s in enumerate(checks):
        x=215+i*295; d.ellipse((x-16,822,x+16,854),fill=GREEN); txt(d,x,838,'✓',20,True,(7,17,34)); txt(d,x,888,s,17,True)
    frames.append(img)
frames[-1].save(root/'results-visual-v2.png',optimize=True)
frames[0].save(root/'results-visual-v2.gif',save_all=True,append_images=frames[1:],duration=90,loop=0,optimize=True)
print('done')
