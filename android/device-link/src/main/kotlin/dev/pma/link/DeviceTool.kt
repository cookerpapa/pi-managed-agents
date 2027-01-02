package dev.pma.link

import org.json.JSONArray
import org.json.JSONObject

/** Check isActive immediately before a local action, including after switching threads. */
class DeviceCall(val operationId: String, val deadline: Long, val isActive: () -> Boolean)

data class ToolResult(val text: String, val isError: Boolean = false)

/** A fixed app-owned action. The callback runs on a worker thread. */
class DeviceTool(
    val name: String,
    val description: String,
    val inputSchema: JSONObject = JSONObject(
        """{"type":"object","properties":{},"required":[],"additionalProperties":false}"""
    ),
    val execute: (JSONObject, DeviceCall) -> ToolResult
)

internal fun String.validText() = '\u0000' !in this && toByteArray().toString(Charsets.UTF_8) == this
internal fun String.bytes() = toByteArray().size
private fun JSONObject.fields() = keys().asSequence().toList()
private fun JSONArray.values() = (0 until length()).map { get(it) }
private val name = Regex("[A-Za-z0-9_.-]{1,128}")
private val field = Regex("[A-Za-z][A-Za-z0-9_]{0,47}")
private val forbidden = setOf("constructor", "prototype", "__proto__")

// Keep a private copy so an application cannot accidentally change what it offered after pairing.
internal class Catalog(tools: List<DeviceTool>) {
    private val entries = tools.associateBy { it.name }
    private val schemas = tools.associate { it.name to JSONObject(it.inputSchema.toString()) }
    val text: String

    init {
        require(tools.isNotEmpty() && tools.size == entries.size)
        val list = JSONArray()
        for (tool in tools) {
            require(name.matches(tool.name) && tool.name !in forbidden)
            val description = tool.description
            require(description.validText() && description.codePointCount(0, description.length) in 1..512)
            require(description.none { it < ' ' || it == '\u007f' })
            val schema = schemas.getValue(tool.name)
            require(schema.opt("type") == "object")
            checkSchema(schema)
            list.put(JSONObject().put("name", tool.name).put("description", description).put("inputSchema", schema))
        }
        text = list.toString()
        require(text.bytes() <= 256 * 1024)
    }

    fun resolve(args: JSONObject): ((DeviceCall) -> ToolResult)? {
        val tool = entries[args.opt("tool") as? String] ?: return null
        val input = args.opt("arguments") as? JSONObject ?: return null
        if (args.length() != 2 || args.toString().bytes() > 32768) return null
        if (!accepts(schemas.getValue(tool.name), input)) return null
        return { call -> tool.execute(input, call) }
    }
}

// Check the same closed parameter vocabulary at declaration time and on each invocation.
private fun checkSchema(root: JSONObject) {
    var nodes = 96
    fun visit(schema: JSONObject, depth: Int) {
        require(depth <= 6 && --nodes >= 0)
        val keywords = when (schema.opt("type")) {
            "object" -> {
                val properties = schema.getJSONObject("properties")
                val required = schema.getJSONArray("required").values()
                require(schema.opt("additionalProperties") == false && properties.length() <= 16)
                require(required.distinct().size == required.size && required.all { it is String && properties.has(it) })
                for (key in properties.fields()) {
                    require(field.matches(key) && key !in forbidden)
                    visit(properties.getJSONObject(key), depth + 1)
                }
                setOf("properties", "required", "additionalProperties")
            }
            "array" -> {
                visit(schema.getJSONObject("items"), depth + 1)
                setOf("items", "minItems", "maxItems")
            }
            "string" -> setOf("enum", "minLength", "maxLength")
            "integer", "number" -> setOf("enum", "minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum")
            "boolean" -> setOf("enum")
            else -> throw IllegalArgumentException("Unsupported parameter type")
        }
        require(schema.fields().all { it == "type" || it == "description" || it in keywords })
    }
    visit(root, 0)
}

private fun accepts(root: JSONObject, arguments: JSONObject): Boolean {
    var nodes = 1024
    fun visit(schema: JSONObject, value: Any): Boolean {
        if (--nodes < 0) return false
        fun bound(key: String, fallback: Double) = (schema.opt(key) as? Number)?.toDouble() ?: fallback
        val type = schema.get("type")
        val valid = when (type) {
            "object" -> {
                if (value !is JSONObject || value.length() > 16) return false
                val properties = schema.getJSONObject("properties")
                schema.getJSONArray("required").values().all { value.has(it as String) } &&
                    value.fields().all { key ->
                        properties.has(key) && visit(properties.getJSONObject(key), value.get(key))
                    }
            }
            "array" -> {
                if (value !is JSONArray || value.length() > nodes) return false
                val items = schema.getJSONObject("items")
                value.length() >= bound("minItems", 0.0) && value.length() <= bound("maxItems", 1024.0) &&
                    (0 until value.length()).all { visit(items, value.get(it)) }
            }
            "string" -> {
                if (value !is String || !value.validText()) return false
                val length = value.codePointCount(0, value.length)
                length >= bound("minLength", 0.0) && length <= bound("maxLength", 32768.0)
            }
            "boolean" -> value is Boolean
            "number", "integer" -> {
                val n = (value as? Number)?.toDouble() ?: return false
                n.isFinite() && kotlin.math.abs(n) <= 9007199254740991.0 && (type != "integer" || n % 1.0 == 0.0) &&
                    n >= bound("minimum", Double.NEGATIVE_INFINITY) && n <= bound("maximum", Double.POSITIVE_INFINITY) &&
                    n > bound("exclusiveMinimum", Double.NEGATIVE_INFINITY) && n < bound("exclusiveMaximum", Double.POSITIVE_INFINITY)
            }
            else -> false
        }
        if (!valid || !schema.has("enum")) return valid
        return schema.getJSONArray("enum").values().any {
            it == value || (it is Number && value is Number && it.toDouble() == value.toDouble())
        }
    }
    return visit(root, arguments)
}
