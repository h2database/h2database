/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 *  * Initial Developer: H2 Group
 */

// links with the attribute data-toggle show or hide the element with this id
document.addEventListener("click", function(event) {
    var id = event.target.getAttribute("data-toggle");
    if (id) {
        var style = document.getElementById(id).style;
        style.display = style.display == '' ? 'none' : '';
    }
});
