const byId = id => document.getElementById(id);
const rub = minor => (minor / 100).toLocaleString("ru-RU", {maximumFractionDigits: 2}) + " ₽";
const statusLabel = {routing:"Выбор канала", in_progress:"В обработке", pending:"Ожидает", succeeded:"Успешно", failed:"Отказ", needs_review:"На сверке"};
const behaviors = {approve:"Подтверждает оплату", reject:"Отказ до списания", delay:"Задерживает подтверждение"};
async function api(url, method="GET", data, headers={}) {
    const response = await fetch(url, {method, cache:"no-store", headers:{"Content-Type":"application/json", ...headers}, body:JSON.stringify(data)});
    if (!response.ok) throw Error("Ошибка запроса · HTTP " + response.status);
    return response.json();
}
function element(tag, className, text) {
    const node = document.createElement(tag);
    node.className = className;
    node.textContent = text;
    return node;
}
const ledgerFor = id => api("/panel/api/payments/" + id + "/ledger");
function totals(entries) {
    if (entries.some(e => e.charged_amount_minor === null)) return {count:"—", sum:"—"};
    return {count:entries.filter(e => e.charged_amount_minor > 0).length,
        sum:rub(entries.reduce((n,e) => n + e.charged_amount_minor, 0))};
}
function outcome(a, entries) {
    if (a.reason_code === "CHANNEL_NOT_ACCEPTED") return "Канал отказал до списания.";
    if (a.outcome === "succeeded") return "Канал подтвердил списание.";
    if (entries.some(e => e.attempt_id === a.attempt_id && e.charged_amount_minor > 0))
        return "Имитатор списал деньги, но подтверждение задержалось. Платёж ожидает сверки.";
    return a.reason_code || "Ожидается ответ канала.";
}
async function controls() {
    const dialog = byId("editor");
    let settings = await api("/panel/api/settings"), editing;
    function render() {
        byId("channels").replaceChildren();
        for (const [id, config] of Object.entries(settings)) {
            const row = element("div","row","");
            const info = element("div","info","");
            const percent = config.fee_bps ? " + " + config.fee_bps/100 + "%" : "";
            info.append(element("strong","",behaviors[config.behavior]),element("small","","Комиссия " + rub(config.fee_minor) + percent));
            const button = element("button","","Настроить");
            button.setAttribute("aria-label","Настроить канал " + id);
            button.onclick = () => {
                editing = id;
                byId("edtitle").textContent = "Канал " + id;
                byId("mode").value = config.behavior;
                byId("fee").value = config.fee_minor/100;
                byId("percent").value = config.fee_bps/100;
                byId("settings-error").textContent = "";
                dialog.showModal();
            };
            row.append(element("span","letter",id),info,button);
            byId("channels").append(row);
        }
    }
    render();
    byId("cancel").onclick = () => dialog.close();
    byId("editform").onsubmit = async event => {
        event.preventDefault();
        const next = {...settings,[editing]:{behavior:byId("mode").value, fee_minor:Math.round(byId("fee").valueAsNumber*100),fee_bps:Math.round(byId("percent").valueAsNumber*100)}};
        const button = event.submitter;
        button.disabled = true;
        try {
            settings = await api("/panel/api/settings","PUT",next);
            render();
            dialog.close();
        } catch (error) {byId("settings-error").textContent = error.message;}
        finally {button.disabled = false;}
    };
}
async function dashboard() {
    const body = byId("history"), repeat = byId("repeat"), card = byId("open-card");
    let selected, timer, version = 0;
    repeat.disabled = true;
    card.hidden = true;
    byId("title").textContent = "Путь платежа";
    byId("out").textContent = "Проведите первый платёж.";
    function renderRow(row, entries) {
        row.querySelector("[data-route]").textContent = entries.map(e=>e.channel_id).join(" → ") || "—";
        row.querySelector("[data-count]").textContent = totals(entries).count;
    }
    async function watch(id, repeated=false) {
        selected = id;
        clearTimeout(timer);
        const generation = ++version;
        let previous;
        async function update() {
            try {
                const [p,entries] = await Promise.all([api("/payments/"+id),ledgerFor(id)]);
                if (version !== generation) return;
                const row = body.querySelector('[data-id="'+id+'"]');
                renderRow(row,entries);
                row.querySelector("[data-state]").textContent = statusLabel[p.status];
                card.href = "/panel/payments/"+id;
                card.hidden = false;
                repeat.disabled = false;
                byId("title").textContent = "Путь платежа №"+id.slice(0,8)+" · "+rub(p.amount_minor);
                byId("kind").textContent = "Симуляция";
                const steps = p.attempts.map(a=>[a.channel_id,outcome(a,entries)]);
                const signature = JSON.stringify(steps);
                if (signature !== previous) {
                    previous = signature;
                    byId("route").replaceChildren();
                    steps.forEach(([channel,message],index) => {
                        if (index) byId("route").append(element("span","arr","→"));
                        const step = element("div","step","");
                        step.style.setProperty("--delay",index*220+"ms");
                        step.append(element("strong","","Канал "+channel),element("small","",message));
                        byId("route").append(step);
                    });
                }
                const {count,sum} = totals(entries);
                byId("out").textContent = (repeated ? "Повтор: сохранён тот же ID. " : "") + statusLabel[p.status]+" · Списаний в журнале имитатора: "+count+" · "+sum;
                if (["failed","succeeded"].includes(p.status) && count !== "—") return;
            } catch (error) {
                if (version !== generation) return;
                byId("out").textContent = error.message;
            }
            timer = setTimeout(update,1800);
        }
        await update();
    }
    const rows = Array.from(body.querySelectorAll("[data-id]"));
    const requested = new URLSearchParams(location.search).get("selected");
    const active = rows.find(row => row.dataset.id === requested) || rows[0];
    if (active) watch(active.dataset.id);
    repeat.onclick = async () => {
        const id = selected;
        repeat.disabled = true;
        try {
            const replay = await api("/panel/api/payments/"+id+"/repeat","POST");
            if (selected === id) await watch(replay.payment_id,true);
        } catch (error) {byId("out").textContent = error.message;}
        finally {repeat.disabled = false;}
    };
    for (const row of rows.filter(row => row !== active)) {
        try {renderRow(row,await ledgerFor(row.dataset.id));} catch {row.querySelector("[data-count]").textContent = "—";}
    }
}
if (byId("dashboard")) {
    byId("history-status").addEventListener("change", event => {
        location.assign(event.currentTarget.value);
    });
    const strategy = byId("strategy");
    if (strategy) {
        const descriptions = {
            cheapest: "Выбираем доступный канал с самой низкой комиссией для этой суммы.",
            weighted: "Сравниваем комиссию (30%), задержку (20%) и риск отказа (50%) по статистике за последние 5 минут. Выбираем канал с наименьшей оценкой."
        };
        const describe = () => { byId("strategy-hint").textContent = descriptions[strategy.value]; };
        strategy.addEventListener("change", describe);
        describe();
    }
    byId("pay").onsubmit = async event => {
        event.preventDefault();
        const button = event.submitter;
        button.disabled = true;
        try {
            const payment = await api("/payments","POST",{amount_minor:Math.round(byId("amount").valueAsNumber*100),currency:"RUB",recipient:"demo-success", ...(strategy ? {routing_strategy:strategy.value} : {})},{"Idempotency-Key":crypto.randomUUID()});
            location.assign("/panel/payments?selected="+payment.payment_id);
        } catch (error) {byId("out").textContent = error.message; button.disabled=false;}
    };
    controls().catch(error => byId("channels").textContent = error.message);
    dashboard().catch(error => byId("out").textContent = error.message);
}
const ledger = byId("ledger");
if (ledger) {
    async function refresh() {
        try {
            const entries = await ledgerFor(ledger.dataset.id);
            byId("debit").textContent = totals(entries).sum;
            ledger.textContent = entries.map(e => "Канал "+e.channel_id+" · "+(e.charged_amount_minor === null ? "Журнал недоступен" : rub(e.charged_amount_minor))).join(" / ") || "Записей о списании нет.";
            if (["failed","succeeded"].includes(ledger.dataset.status) && totals(entries).count !== "—") return;
            const payment = await api("/payments/"+ledger.dataset.id);
            if (payment.status !== ledger.dataset.status || JSON.stringify(payment.attempts.map(a=>a.outcome)) !== JSON.stringify(JSON.parse(ledger.dataset.outcomes))) {
                location.reload();
                return;
            }
        } catch (error) {ledger.textContent = error.message;}
        setTimeout(refresh,2000);
    }
    refresh();
}
