import csv,random,argparse
p=argparse.ArgumentParser();p.add_argument("--rows",type=int,default=1070000);a=p.parse_args()
r=random.Random(42)
with open("retail.csv","w",newline="") as f:
    w=csv.writer(f);w.writerow(["InvoiceNo","StockCode","Description","Quantity","InvoiceDate","UnitPrice","CustomerID","Country"])
    for i in range(a.rows):
        product=r.randrange(100);q=r.choice([-1,1,2,3,5])
        w.writerow([("C" if q<0 else "")+str(i),product,"Product "+str(product),q,"2025-01-%02d 12:00:00"%(i%28+1),r.randrange(1,100),"" if i%50==0 else r.randrange(10000),"UK"])
