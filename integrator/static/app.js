"use strict";

const availability = document.querySelector("#catalog-availability");
const refreshButton = document.querySelector("#refresh-catalog");
const catalogRows = document.querySelector("#catalog-rows");
const catalogMessage = document.querySelector("#catalog-message");
const form = document.querySelector("#order-form");
const productField = document.querySelector("#product");
const selectedStock = document.querySelector("#selected-stock");
const quantityField = document.querySelector("#quantity");
const quantityHint = document.querySelector("#quantity-hint");
const submitButton = document.querySelector("#submit-order");
const orderResult = document.querySelector("#order-result");
const resultTitle = document.querySelector("#result-title");
const resultText = document.querySelector("#result-text");
const orderDetails = document.querySelector("#order-details");
const retryNote = document.querySelector("#retry-note");

const orderErrorStatuses = {
  VALIDATION_ERROR: 422,
  PRODUCT_NOT_FOUND: 404,
  INSUFFICIENT_STOCK: 409,
  IDEMPOTENCY_CONFLICT: 409,
  CATALOG_UNAVAILABLE: 503,
  ORDERS_UNAVAILABLE: 503,
  ORDER_REJECTED: 503,
  COMPENSATION_FAILED: 503,
  UPSTREAM_INVALID_RESPONSE: 502,
  OUTCOME_UNKNOWN: 202,
};

let products = new Map();
let catalogState = "loading";
let catalogVersion = 0;
let needsStockRefresh = false;
let operation = null;
let sending = false;
let awaitingCompensation = false;

function isText(value) {
  return typeof value === "string" && value.trim().length > 0;
}

async function requestJson(path, options) {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 15000);
  try {
    const response = await fetch(path, {
      ...options,
      redirect: "error",
      cache: "no-store",
      signal: controller.signal,
    });
    let body = null;
    const type = response.headers.get("content-type")?.split(";")[0].trim().toLowerCase();
    if (type === "application/json") {
      try {
        body = await response.json();
      } catch (error) {
        if (!(error instanceof SyntaxError)) throw error;
      }
    }
    return { status: response.status, body };
  } finally {
    clearTimeout(timeout);
  }
}

function readProducts(body) {
  if (!Array.isArray(body?.products)) return null;

  const items = new Map();
  for (const product of body.products) {
    if (!isText(product?.id) || !isText(product.name) ||
        !Number.isSafeInteger(product.stock) || product.stock < 0 || items.has(product.id)) {
      return null;
    }
    items.set(product.id, product);
  }
  return items;
}

function renderProducts() {
  const selectedId = operation?.body.product_id ?? productField.value;
  productField.replaceChildren(new Option("Выберите товар", ""));
  catalogRows.replaceChildren();
  for (const product of products.values()) {
    productField.add(new Option(product.name + " (" + product.id + ")", product.id));

    const row = catalogRows.insertRow();
    const article = document.createElement("th");
    article.scope = "row";
    article.textContent = product.id;
    row.append(article);
    row.insertCell().textContent = product.name;
    const stock = row.insertCell();
    stock.className = "stock-column";
    stock.classList.toggle("stock-empty", product.stock === 0);
    stock.textContent = product.stock;
  }

  if (operation && !products.has(selectedId)) {
    productField.add(new Option(operation.productLabel, selectedId));
  }
  productField.value = products.has(selectedId) || operation ? selectedId : "";
}

function updateControls() {
  const ready = catalogState === "ready" && products.size > 0;
  refreshButton.disabled = sending || catalogState === "loading";
  refreshButton.textContent = catalogState === "loading" ? "Обновляем…" : "Обновить каталог";
  productField.disabled = !ready || operation !== null;
  quantityField.disabled = productField.disabled;
  submitButton.disabled = sending || (!operation && !ready);
  submitButton.textContent = operation ? "Повторить проверку" : "Оформить заказ";
  if (sending) submitButton.textContent = "Выполняем запрос…";

  const product = products.get(productField.value);
  if (catalogState === "loading") selectedStock.textContent = "Загружаем остатки…";
  else if (catalogState === "error") selectedStock.textContent = "Актуальный остаток недоступен.";
  else if (products.size === 0) selectedStock.textContent = "Нет товаров для оформления.";
  else if (product) selectedStock.textContent = "Доступно: " + product.stock + " шт.";
  else selectedStock.textContent = "Выберите товар, чтобы узнать остаток.";
}

function setCatalogState(state, message, tone = state) {
  catalogState = state;
  availability.dataset.state = state;
  availability.textContent = {
    loading: "Проверяем каталог…",
    ready: "Каталог доступен",
    error: "Каталог недоступен",
  }[state];
  catalogMessage.dataset.state = tone;
  catalogMessage.textContent = message;
  updateControls();
}

async function refreshCatalog() {
  const version = ++catalogVersion;
  setCatalogState("loading", "Загружаем товары…");

  let message = "Не удалось связаться с каталогом. Попробуйте обновить его.";
  try {
    const { status, body } = await requestJson("/api/products");
    if (version !== catalogVersion) return;
    if (status === 200) {
      const items = readProducts(body);
      if (items) {
        products = items;
        needsStockRefresh = false;
        renderProducts();
        setCatalogState("ready", products.size ? "" : "В каталоге пока нет товаров.");
        return;
      }
      message = "Каталог вернул некорректный ответ. Попробуйте обновить его.";
    } else if (status === 502) {
      message = "Каталог вернул некорректный ответ. Попробуйте обновить его.";
    } else if (status === 503) {
      message = "Сервис каталога недоступен. Попробуйте обновить каталог.";
    }
  } catch {
    if (version !== catalogVersion) return;
  }

  if (needsStockRefresh) {
    setCatalogState("error", "После оформления заказа остатки не обновились. Обновите каталог.", "warning");
  } else {
    setCatalogState("error", products.size ? message + " Показаны последние полученные остатки." : message);
  }
}

function showResult(state, title, text, order = null) {
  orderResult.dataset.state = state;
  resultTitle.textContent = title;
  resultText.textContent = text;
  orderDetails.hidden = !order;
  if (order) {
    document.querySelector("#result-order-id").textContent = order.order_id;
    document.querySelector("#result-product").textContent = operation.productLabel;
    document.querySelector("#result-quantity").textContent = order.quantity + " шт.";
  }
  retryNote.hidden = state !== "pending";
  orderResult.hidden = false;
}

function isMatchingOrder(body, current) {
  return isText(body?.order_id) && isText(body.request_id) && body.status === "created" &&
    body.operation_id === current.key && body.product_id === current.body.product_id &&
    body.quantity === current.body.quantity;
}

function readOrderError(status, body, current, retrying) {
  const code = body?.error?.code;
  if (!isText(code) || orderErrorStatuses[code] !== status ||
      !isText(body.error.message) || !isText(body.request_id)) return null;

  if (code === "VALIDATION_ERROR") {
    return !retrying && (body.operation_id === undefined || body.operation_id === current.key)
      ? body.error : null;
  }
  return body.operation_id === current.key ? body.error : null;
}

function finishOperation() {
  operation = null;
  awaitingCompensation = false;
}

function showUnknown(reason) {
  if (awaitingCompensation) {
    showResult("pending", "Восстановление остатка не подтверждено", reason);
  } else {
    showResult("pending", "Результат заказа пока неизвестен", reason);
  }
}

async function sendOrder(retrying) {
  const current = operation;
  sending = true;
  updateControls();
  showResult("sending", retrying ? "Проверяем операцию…" : "Оформляем заказ…", "");

  try {
    const { status, body } = await requestJson("/api/orders", {
      method: "POST",
      headers: { "Content-Type": "application/json", "Idempotency-Key": current.key },
      body: current.json,
    });

    if ((status === 200 || status === 201) && isMatchingOrder(body, current)) {
      showResult("success", "Заказ оформлен", "", body);
      finishOperation();
      needsStockRefresh = true;
      void refreshCatalog();
      return;
    }

    const error = readOrderError(status, body, current, retrying);
    if (!error) {
      showUnknown("Не удалось подтвердить результат по ответу сервера. Нажмите «Повторить проверку».");
    } else if (error.code === "OUTCOME_UNKNOWN" || error.code === "COMPENSATION_FAILED") {
      awaitingCompensation = error.code === "COMPENSATION_FAILED";
      showUnknown("Нажмите «Повторить проверку», чтобы продолжить операцию.");
    } else {
      showResult("rejected", "Заказ отклонён", error.message);
      finishOperation();
      if (retrying || ["ORDER_REJECTED", "INSUFFICIENT_STOCK", "CATALOG_UNAVAILABLE"].includes(error.code)) {
        void refreshCatalog();
      }
    }
  } catch {
    showUnknown("Ответ от сервера не получен. Нажмите «Повторить проверку».");
  } finally {
    sending = false;
    updateControls();
  }
}

function clearQuantityError() {
  quantityField.removeAttribute("aria-invalid");
  quantityHint.removeAttribute("data-state");
  quantityHint.textContent = "Укажите целое число от 1.";
}

form.addEventListener("submit", (event) => {
  event.preventDefault();
  if (sending) return;

  if (operation) {
    void sendOrder(true);
    return;
  }
  if (catalogState !== "ready" || !products.size) return;

  const product = products.get(productField.value);
  if (!product) {
    showResult("rejected", "Выберите товар", "Укажите товар из каталога, чтобы оформить заказ.");
    productField.focus();
    return;
  }

  const quantity = quantityField.valueAsNumber;
  if (!Number.isSafeInteger(quantity) || quantity <= 0) {
    quantityField.setAttribute("aria-invalid", "true");
    quantityHint.dataset.state = "error";
    quantityHint.textContent = "Введите целое положительное количество.";
    quantityField.focus();
    return;
  }

  const body = Object.freeze({ product_id: product.id, quantity });
  operation = Object.freeze({
    key: crypto.randomUUID(),
    body,
    json: JSON.stringify(body),
    productLabel: product.name + " (" + product.id + ")",
  });
  void sendOrder(false);
});

productField.addEventListener("change", updateControls);
quantityField.addEventListener("input", clearQuantityError);
refreshButton.addEventListener("click", () => void refreshCatalog());
void refreshCatalog();
