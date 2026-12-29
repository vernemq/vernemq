function on_auth_m5(auth)
    local data = auth.mqtt.properties.p_authentication_data

    if data == "OWNER_START" then
        return
    end
    if data == "OWNER_FINISH" then
        return false
    end
    if data == "PIN_NEXT_START" then
        return {
            reason_code = 24,
            plugin_state = {owner = "next"}
        }
    end
    if data == "PIN_NEXT" then
        assert(auth.plugin_state.owner == "next")
        return
    end
    if data == "PIN_INVALID_START" then
        return {
            reason_code = 24,
            plugin_state = {owner = "invalid"}
        }
    end
    if data == "PIN_INVALID" then
        assert(auth.plugin_state.owner == "invalid")
        return true
    end
    if data == "SELECT_ERROR" then
        return false
    end
    if data == "DISAPPEAR_START" then
        return {
            reason_code = 24,
            plugin_state = {owner = "disappear"}
        }
    end

    return
end

hooks = {
    on_auth_m5 = on_auth_m5,
}
