(() => {
    if (!HTMLFormElement.prototype.requestSubmit) return;

    for (const form of document.querySelectorAll("[data-planning-filter]")) {
        const button = form.querySelector("[data-planning-filter-submit]");
        if (button) button.hidden = true;
        for (const control of form.querySelectorAll('select, input[type="date"]')) {
            control.addEventListener("change", () => form.requestSubmit());
        }
    }

    const board = document.querySelector("[data-planning-board]");
    if (!board) return;

    let order = null;
    let highlightedSlot = null;
    let submitting = false;

    function highlight(slot) {
        if (highlightedSlot === slot) return;
        highlightedSlot?.classList.remove("is-drop-target");
        highlightedSlot = slot;
        highlightedSlot?.classList.add("is-drop-target");
    }

    function targetSlot(event) {
        const day = event.target.closest("[data-planning-day]");
        if (!day) return null;
        const slots = day.querySelectorAll("[data-planning-time]");
        const { top, height } = day.getBoundingClientRect();
        const index = Math.floor((event.clientY - top) / height * slots.length);
        const slot = slots[index];
        return slot && !slot.hasAttribute("data-planning-chiuso") ? { day, slot } : null;
    }

    function clearDrag() {
        highlight(null);
        order?.classList.remove("is-dragging");
        order = null;
    }

    for (const handle of board.querySelectorAll("[data-planning-handle]")) {
        handle.draggable = true;
    }
    board.querySelector("[data-planning-instructions]").hidden = false;

    board.addEventListener("dragstart", (event) => {
        const handle = event.target.closest("[data-planning-handle]");
        if (!handle || !event.dataTransfer || submitting) return;

        order = handle.closest("[data-planning-order]");
        order.classList.add("is-dragging");
        event.dataTransfer.effectAllowed = "move";
        event.dataTransfer.setData("text/plain", "Ordine di produzione");
    });

    board.addEventListener("dragover", (event) => {
        if (!order) return;
        const target = targetSlot(event);
        highlight(target?.slot ?? null);
        if (!target) return;
        event.preventDefault();
        event.dataTransfer.dropEffect = "move";
    });

    board.addEventListener("dragleave", (event) => {
        if (highlightedSlot && !highlightedSlot.parentElement.contains(event.relatedTarget)) highlight(null);
    });
    board.addEventListener("dragend", clearDrag);

    board.addEventListener("drop", (event) => {
        if (!order || submitting) return;
        const target = targetSlot(event);
        if (!target) return;
        event.preventDefault();

        const { day, slot } = target;
        const start = slot.dataset.planningTime;
        const form = order.querySelector("[data-planning-form]");
        const alreadyPlannedHere = order.closest("[data-planning-day]") === day
            && order.dataset.planningStart === start;
        clearDrag();
        if (alreadyPlannedHere) return;

        form.elements.namedItem("giorno").value = day.dataset.planningDay;
        form.elements.namedItem("ora_inizio").value = start;
        form.requestSubmit(form.querySelector("[data-planning-save]"));
    });

    board.addEventListener("submit", (event) => {
        if (submitting) {
            event.preventDefault();
            return;
        }
        submitting = true;
    });
    window.addEventListener("pageshow", () => { submitting = false; });
})();
