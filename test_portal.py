import threading, unittest, urllib.request, csv, io
from http.server import ThreadingHTTPServer
import portal
class PortalTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app=portal.load_project()
        cls.server=ThreadingHTTPServer(("127.0.0.1",0),portal.handler(cls.app))
        cls.thread=threading.Thread(target=cls.server.serve_forever,daemon=True);cls.thread.start()
        cls.url="http://127.0.0.1:"+str(cls.server.server_port)
    @classmethod
    def tearDownClass(cls):cls.server.shutdown();cls.server.server_close();cls.thread.join()
    def fetch(self,query):
        with urllib.request.urlopen(self.url+"/"+query) as r:return r.read().decode()
    def test_pages(self):
        self.assertGreaterEqual(len(self.app["pages"]),6)
        for k,p in self.app["pages"].items():
            with self.subTest(page=k):
                self.assertIn(portal.E(p["title"]),self.fetch("?page="+k))
    def test_records_exports_and_details(self):
        for k,p in self.app["pages"].items():
            if not p["rows"]:continue
            self.assertIn("Record details",self.fetch("?page="+k+"&detail=0"))
            rows=list(csv.reader(io.StringIO(self.fetch("?page="+k+"&export=csv"))))
            self.assertEqual(len(rows)-1,len(p["rows"]))
            self.assertIn("No matching records",self.fetch("?page="+k+"&q=zznorecordxzz"))
            self.assertEqual(0,len(list(csv.DictReader(io.StringIO(self.fetch("?page="+k+"&export=csv&q=zznorecordxzz"))))))
    def test_filters_and_sort(self):
        for k,p in self.app["pages"].items():
            for f in p["filters"]:
                if not p["rows"]:continue
                v=str(p["rows"][0][f])
                _,_,rs=portal.visible(self.app,{"page":k,"f_"+f:v,"sort":f})
                self.assertTrue(rs)
                self.assertTrue(all(str(r[f])==v for _,r in rs))
if __name__=="__main__":unittest.main()
