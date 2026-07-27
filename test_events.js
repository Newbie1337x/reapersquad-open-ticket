const { opendiscord } = require("@open-discord-bots/framework");

console.log("=== OPENDISCORD EVENTS ===");
console.log(Object.keys(opendiscord.events || {}));

console.log("=== OPENDISCORD ACTIONS ===");
console.log(Object.keys(opendiscord.actions || {}));
