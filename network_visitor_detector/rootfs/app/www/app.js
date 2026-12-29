const $=id=>document.getElementById(id);
const TXT={
 en:{subtitle:"Manage devices discovered on your network",unknown:"Unknown",permanent:"Home",visitor:"Visitor",ignored:"Ignored",refresh:"Refresh",settings:"Settings",search:"Search name, entity, MAC or source",name:"Name",entities:"Tracker entities",mac:"MAC",category:"Category",home:"● home",away:"away",stale:"stale",onlyStale:"Stale only",selected:"selected",move:"Move to",delete:"Delete",confirm:"Delete these away devices and their tracker entities from Home Assistant?",active:"Warning: this many tracker entities are still actively provided and may return:",mqttMissing:"MQTT sensor publishing is not enabled. The detector itself remains fully operational. Enable MQTT and configure a broker in Settings when you want the sensors.",mqttFail:"MQTT is enabled but the broker cannot currently be reached. Detection continues; sensor publishing will resume automatically.",mqttOk:"MQTT connected — sensors are being published.",mqttPublishFail:"MQTT is connected, but sensor publication failed. Check the app log.",saved:"Settings saved.",testOk:"MQTT connection successful.",mqttDisabled:"MQTT is disabled.",mqttDetected:"An MQTT broker is available. Enable sensor publishing in Settings when you are ready.",mqttHelp:"MQTT is optional. Device detection and management continue to work without a broker.",rename:"Rename",merge:"Merge into selected target",split:"Split",forget:"Forget",save:"Save settings",test:"Test MQTT connection"},
 nl:{subtitle:"Beheer apparaten die op je netwerk worden ontdekt",unknown:"Onbekend",permanent:"Vast",visitor:"Tijdelijk",ignored:"Negeren",refresh:"Vernieuwen",settings:"Instellingen",search:"Zoek op naam, entiteit, MAC of bron",name:"Naam",entities:"Tracker-entiteiten",mac:"MAC",category:"Categorie",home:"● thuis",away:"niet thuis",stale:"verouderd",onlyStale:"Alleen verouderde",selected:"geselecteerd",move:"Verplaatsen naar",delete:"Verwijderen",confirm:"Deze apparaten die niet thuis zijn en hun tracker-entiteiten verwijderen uit Home Assistant?",active:"Let op: zoveel tracker-entiteiten worden nog actief geleverd en kunnen terugkomen:",mqttMissing:"MQTT-sensorpublicatie is niet ingeschakeld. De detector blijft volledig werken. Schakel MQTT in en configureer een broker via Instellingen als je de sensors wilt publiceren.",mqttFail:"MQTT is ingeschakeld, maar de broker is momenteel niet bereikbaar. Detectie blijft werken; sensorpublicatie wordt automatisch hervat.",mqttOk:"MQTT verbonden — sensors worden gepubliceerd.",mqttPublishFail:"MQTT is verbonden, maar het publiceren van sensors is mislukt. Controleer het app-logboek.",mqttDisabled:"MQTT is uitgeschakeld.",mqttDetected:"Er is een MQTT-broker gevonden. Schakel sensorpublicatie in via Instellingen wanneer je zover bent.",mqttHelp:"MQTT is optioneel. Apparaatdetectie en beheer blijven werken zonder broker.",saved:"Instellingen opgeslagen.",testOk:"MQTT-verbinding geslaagd.",rename:"Hernoemen",merge:"Samenvoegen met geselecteerd doel",split:"Loskoppelen",forget:"Vergeten",save:"Instellingen opslaan",test:"MQTT-verbinding testen"}
};
function getLanguage() {
  let haLanguage = "en";

  try {
    haLanguage =
      window.parent.document
        .querySelector("home-assistant")
        ?.hass?.language || "en";
  } catch (error) {
    console.warn("Could not read Home Assistant language:", error);
  }

  const language = String(haLanguage)
    .toLowerCase()
    .split(/[-_]/)[0];

  return Object.prototype.hasOwnProperty.call(TXT, language)
    ? language
    : "en";
}

let lang = getLanguage();
let T = TXT[lang];

let devices = [];
let tab = "unknown";
let selected = new Set();
let onlyStale = false;
async function api(path,method="GET",body){let r=await fetch("./api/"+path,{method,headers:{"Content-Type":"application/json"},body:body?JSON.stringify(body):undefined});let j=await r.json();if(!r.ok)throw Error(j.message||"Request failed");return j}
function esc(s){return String(s??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]))}
async function refresh(){try{devices=await api("devices");render();}catch(e){$("devices").textContent=e.message}}
async function status(){try{let s=await api("status");$("haStatus").className="dot "+(s.home_assistant_connected?"good":"bad");$("mqttStatus").className="dot "+(s.mqtt_connected?(s.mqtt_publish_error?"bad":"good"):s.mqtt_enabled?"bad":"");$("haText").textContent="Home Assistant";$("mqttText").textContent=s.mqtt_connected?(s.mqtt_publish_error?"MQTT publish error":"MQTT connected"):s.mqtt_enabled?"MQTT unavailable":"MQTT optional";$("mqttNotice").classList.remove("hidden");$("mqttNotice").textContent=s.mqtt_connected?(s.mqtt_publish_error?T.mqttPublishFail:T.mqttOk):s.mqtt_enabled?T.mqttFail:(s.mqtt_available?T.mqttDetected:T.mqttMissing);}catch(e){}}
function render(){let q=$("search").value.toLowerCase();let cats=["unknown","permanent","visitor","ignored"];$("tabs").innerHTML=cats.map(c=>`<button data-tab="${c}" class="${tab===c?"active":""}">${T[c]} (${devices.filter(d=>d.category===c).length})</button>`).join("");$("tabs").querySelectorAll("button").forEach(b=>b.onclick=()=>{tab=b.dataset.tab;selected.clear();render()});
let rows=devices.filter(d=>d.category===tab&&(!onlyStale||d.stale)&&[d.name,d.mac,...d.trackers,...d.source].join(" ").toLowerCase().includes(q)).sort((a,b)=>Number(b.present)-Number(a.present)||a.name.localeCompare(b.name));
let chosen=[...selected];$("bulk").innerHTML=`<label><input id="staleOnly" type="checkbox" ${onlyStale?"checked":""}> ${T.onlyStale}</label><span>${chosen.length} ${T.selected}</span>${cats.filter(c=>c!==tab).map(c=>`<button data-move="${c}" ${chosen.length?"":"disabled"}>${T.move}: ${T[c]}</button>`).join("")}<button id="renameBtn" ${chosen.length===1?"":"disabled"}>${T.rename}</button><button id="mergeBtn" ${chosen.length>1?"":"disabled"}>${T.merge||"Merge selected into first"}</button><button id="forgetBtn" ${chosen.length?"":"disabled"}>${T.forget}</button><button id="deleteBtn" ${chosen.length?"":"disabled"}>${T.delete}</button>`;
$("staleOnly").onchange=e=>{onlyStale=e.target.checked;selected.clear();render()};
$("bulk").querySelectorAll("[data-move]").forEach(b=>b.onclick=()=>act("classify",{devices:chosen,category:b.dataset.move}));
$("renameBtn").onclick=async()=>{let d=devices.find(x=>x.id===chosen[0]);let n=prompt(T.rename,d?.name||"");if(n!==null)act("rename",{device:chosen[0],name:n})};
$("mergeBtn").onclick=()=>{if(chosen.length>1)act("merge",{target:chosen[0],devices:chosen.slice(1)})};$("forgetBtn").onclick=()=>act("forget",{devices:chosen});
$("deleteBtn").onclick=()=>{let eligible=devices.filter(d=>selected.has(d.id)&&!d.at_home);if(eligible.length){let active=eligible.filter(d=>!d.stale).length;let warning=active?`\n\n${T.active} ${active}`:"";if(confirm(T.confirm+warning))act("delete",{devices:eligible.map(d=>d.id)})}};
$("devices").innerHTML=`<div class="tablewrap"><table><thead><tr><th><input id="all" type="checkbox"></th><th>${T.name}</th><th>${T.entities}</th><th>${T.mac}</th><th>${T.category}</th></tr></thead><tbody>${rows.map(d=>`<tr><td><input type="checkbox" data-id="${esc(d.id)}" ${selected.has(d.id)?"checked":""}></td><td><span class="name">${esc(d.name)}</span><small class="sub">${d.present?T.home:d.stale?T.away+" · "+T.stale:T.away}</small></td><td>${d.trackers.map(t=>`<div class="tracker-line"><span>${esc(t)}</span>${d.trackers.length>1?`<button class="split" data-split-device="${esc(d.id)}" data-split-tracker="${esc(t)}">${T.split}</button>`:""}</div>`).join("")}<small class="sub">${d.source.map(esc).join(", ")}</small></td><td>${esc(d.mac||"-")}</td><td><select class="category" data-category="${esc(d.id)}">${cats.map(c=>`<option value="${c}" ${d.category===c?"selected":""}>${T[c]}</option>`).join("")}</select></td></tr>`).join("")}</tbody></table></div>`;
$("all").onchange=e=>{rows.forEach(d=>e.target.checked?selected.add(d.id):selected.delete(d.id));render()};
$("devices").querySelectorAll("[data-id]").forEach(b=>b.onchange=()=>{b.checked?selected.add(b.dataset.id):selected.delete(b.dataset.id);render()});
$("devices").querySelectorAll("[data-category]").forEach(b=>b.onchange=()=>act("classify",{devices:[b.dataset.category],category:b.value}));
$("devices").querySelectorAll("[data-split-tracker]").forEach(b=>b.onclick=()=>act("split",{device:b.dataset.splitDevice,tracker:b.dataset.splitTracker}));
}
async function act(path,body){try{devices=await api(path,"POST",body);selected.clear();render();status()}catch(e){alert(e.message)}}
async function loadSettings(){let s=await api("settings");$("mqttEnabled").checked=!!s.mqtt_enabled;$("mqttHost").value=s.mqtt_host||"core-mosquitto";$("mqttPort").value=s.mqtt_port||1883;$("mqttUser").value=s.mqtt_username||"";$("mqttPass").value="";$("awayDelay").value=s.away_delay??5;$("notifyServices").value=(s.notify_services||[]).join(", ")}
$("settingsOpen").onclick=async()=>{$("settings").classList.remove("hidden");await loadSettings()};
$("settingsClose").onclick=()=>$("settings").classList.add("hidden");
$("saveSettings").onclick=async()=>{let body={mqtt_enabled:$("mqttEnabled").checked,mqtt_host:$("mqttHost").value,mqtt_port:Number($("mqttPort").value),mqtt_username:$("mqttUser").value,away_delay:Number($("awayDelay").value),notify_services:$("notifyServices").value.split(",").map(s=>s.trim()).filter(Boolean)};if($("mqttPass").value)body.mqtt_password=$("mqttPass").value;try{await api("settings","POST",body);$("settingsResult").textContent=T.saved;status()}catch(e){$("settingsResult").textContent=e.message}};
$("testMqtt").onclick=async()=>{let r=await api("mqtt-test","POST",{});$("settingsResult").textContent=r.message};
$("refresh").textContent=T.refresh;$("settingsOpen").textContent=T.settings;$("search").placeholder=T.search;$("subtitle").textContent=T.subtitle;$("mqttHelp").textContent=T.mqttHelp;
$("search").oninput=render;refresh();status();setInterval(()=>{refresh();status()},30000);
