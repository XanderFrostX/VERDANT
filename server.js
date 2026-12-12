const express=require("express"),path=require("path");
const app=express(),PORT=process.env.PORT||3000;
const BASE="https://external-api.kalshi.com/trade-api/v2";
app.use(express.static(path.join(__dirname,"public")));
async function get(endpoint){
 const c=new AbortController(),t=setTimeout(()=>c.abort(),12000);
 try{const r=await fetch(BASE+endpoint,{signal:c.signal,headers:{Accept:"application/json"}});
 if(!r.ok)throw new Error("Kalshi HTTP "+r.status);return await r.json();}
 finally{clearTimeout(t);}
}
app.get("/api/health",(_q,s)=>s.json({status:"ok",service:"VERDANT read-only"}));
app.get("/api/kalshi/markets",async(_q,s)=>{try{
 const d=await get("/markets?status=open&limit=200"),a=Array.isArray(d.markets)?d.markets:[];
 const m=a.filter(x=>[x.ticker,x.title,x.subtitle,x.event_ticker,x.series_ticker].filter(Boolean).join(" ").toLowerCase().match(/btc|bitcoin/));
 s.json({source:"Kalshi public market data",count:m.length,markets:m});
 }catch(e){console.error("Kalshi request:",e.message);s.status(502).json({error:"Could not retrieve markets",detail:e.name==="AbortError"?"Request timed out":e.message});}});
app.get("/api/kalshi/market/:ticker",async(q,s)=>{if(!/^[A-Za-z0-9_-]+$/.test(q.params.ticker))return s.status(400).json({error:"Invalid ticker"});
 try{s.json(await get("/markets/"+encodeURIComponent(q.params.ticker)));}
 catch(e){console.error("Kalshi lookup:",e.message);s.status(502).json({error:"Could not retrieve market",detail:e.message});}});
app.get("*",(_q,s)=>s.sendFile(path.join(__dirname,"public","index.html")));
app.listen(PORT,"0.0.0.0",()=>console.log("VERDANT listening on "+PORT));