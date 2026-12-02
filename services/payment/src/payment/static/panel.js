const statuses = {routing:"Выбор канала",in_progress:"В обработке",pending:"Ожидает",succeeded:"Успешно",failed:"Отказ",needs_review:"Требует сверки",unknown:"Исход неизвестен"};
async function json(url, method="GET", data, headers={}) {
    const response = await fetch(url, {method, headers: {"Content-Type":"application/json", ...headers},
        body: data === undefined ? undefined : JSON.stringify(data), cache:"no-store"});
    if (!response.ok) throw Error("Запрос не выполнен (HTTP " + response.status + ")");
    return response.json();
}

const settingsForm = document.querySelector("#settings-form");
if (settingsForm) {
    const fields = [...settingsForm.querySelectorAll("fieldset")];
    const message = document.querySelector("#settings-message");
    json("/panel/api/settings").then(config => {
        for (const field of fields) {
            const row = config[field.dataset.channel];
            field.elements.fee_minor.value = row.fee_minor;
            field.elements.percent.value = row.fee_bps / 100;
            field.elements.behavior.value = row.behavior;
            field.disabled = false;
        }
        settingsForm.querySelector("button").disabled = false;
    }).catch(error => message.textContent = error.message);
    settingsForm.onsubmit = async event => {
        event.preventDefault();
        const config = {};
        for (const field of fields) {
            config[field.dataset.channel] = {fee_minor: Number(field.elements.fee_minor.value),
                fee_bps: Math.round(Number(field.elements.percent.value)*100), behavior:field.elements.behavior.value};
        }
        const button = settingsForm.querySelector("button");
        button.disabled = true;
        try {await json("/panel/api/settings","PUT",config); message.textContent = "Сохранено для новых платежей.";}
        catch (error) {message.textContent = error.message;}
        finally {button.disabled = false;}
    };

    let selected = null, generation = 0, timer;
    const status = document.querySelector("#journey-status");
    const attempts = document.querySelector("#journey-attempts");
    const repeat = document.querySelector("#repeat");
    const link = document.querySelector("#selected-payment");

    async function refreshHistory() {
        const response = await fetch(location.href, {cache:"no-store"});
        if (!response.ok) throw Error("Не удалось обновить историю");
        const parsed = new DOMParser().parseFromString(await response.text(),"text/html");
        const history = parsed.querySelector("#history");
        if (history) document.querySelector("#history").replaceWith(history);
    }
    function watch(id) {
        clearTimeout(timer);
        const current = ++generation;
        selected = id;
        link.href = "/panel/payments/" + id;
        link.textContent = "Карточка платежа " + id;
        link.hidden = false;
        repeat.disabled = false;
        attempts.replaceChildren();
        status.textContent = "Получаем состояние…";
        let lastState = "";
        async function poll() {
            try {
                const p = await json("/payments/" + id);
                if (current !== generation) return;
                status.textContent = statuses[p.status] || p.status;
                for (const [index, a] of p.attempts.entries()) {
                    const li = attempts.children[index] || document.createElement("li");
                    li.textContent = "Попытка " + a.number + " · Канал " + a.channel_id + " · " +
                        (statuses[a.outcome] || "Ожидается ответ") + (a.reason_code ? " · " + a.reason_code : "");
                    if (!li.parentNode) attempts.append(li);
                }
                if (lastState !== p.status) {await refreshHistory(); lastState=p.status;}
                if (current === generation && !["succeeded","failed"].includes(p.status))
                    timer = setTimeout(poll, p.status === "needs_review" ? 3000 : 900);
            } catch (error) {
                if (current === generation) {status.textContent=error.message; timer=setTimeout(poll,3000);}
            }
        }
        poll();
    }
    document.addEventListener("click", event => {
        const button = event.target.closest("[data-watch]");
        if (button) watch(button.dataset.watch);
    });
    repeat.onclick = async () => {
        const id = selected;
        repeat.disabled = true;
        try {
            const replay = await json("/panel/api/payments/"+id+"/repeat", "POST");
            if (selected === id) watch(replay.payment_id);
        } catch (error) {status.textContent=error.message;}
        finally {repeat.disabled=false;}
    };
    const form = document.querySelector("#payment-form");
    form.onsubmit = async event => {
        event.preventDefault();
        const button = form.querySelector("button");
        button.disabled = true;
        try {
            const p = await json("/payments", "POST", {amount_minor:Math.round(Number(form.elements.amount.value)*100),
                currency:"RUB", recipient:form.elements.recipient.value}, {"Idempotency-Key":crypto.randomUUID()});
            watch(p.payment_id);
        } catch (error) {status.textContent=error.message;}
        finally {button.disabled=false;}
    };
}
const ledger = document.querySelector("[data-ledger]");
if (ledger) {
    const id = ledger.dataset.ledger;
    json("/panel/api/payments/"+id+"/ledger").then(entries => {
        ledger.replaceChildren();
        if (!entries.length) ledger.textContent="Попыток пока нет.";
        for (const entry of entries) {
            const line = document.createElement("p");
            const amount = entry.charged_amount_minor;
            line.textContent = "Канал "+entry.channel_id+" · "+ (amount === null ? "Журнал недоступен" :
                (amount === 0 ? "Списаний нет" : "Списано "+(amount/100).toLocaleString("ru-RU",{minimumFractionDigits:2})+" ₽"));
            ledger.append(line);
        }
    }).catch(error => ledger.textContent=error.message);
    if (ledger.dataset.live === "true") setTimeout(async function update() {
        try {
            const current=await json("/payments/"+id);
            if(current.status!==ledger.dataset.status || JSON.stringify(current.attempts.map(a=>a.outcome))!==JSON.stringify(JSON.parse(ledger.dataset.outcomes))) {
                location.reload(); return;
            }
        } catch {}
        setTimeout(update,2500);
    },1500);
}
