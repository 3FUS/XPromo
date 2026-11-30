from fastapi import APIRouter, Depends, Query

from core.security import get_current_user
from schemas.schemas import XstoreConfigurationSubmit
from service import get_db, xconfig_service
from utils.logger import app_logger
from utils.translator import get_message

router = APIRouter(prefix="/Xconfiguration", tags=["XStore_configuration"])


@router.get("/templates")
async def list_xstore_templates(
        org_id: str = Query(None, description="组织ID,用于加载 org 级配置"),
        configuration_class: str = Query(None, description="可选,只返回指定模板"),
        lang: str = Query("en", description="语言: en/zh/zh_tw/jp"),
        session=Depends(get_db)
        # user_id=Depends(get_current_user)
):
    """列出某组织下可用的配置模板(configuration_class)清单"""
    try:
        data = xconfig_service.list_template_classes(session, org_id, lang)
        if configuration_class:
            data = [d for d in data if d.get("configuration_class") == configuration_class]
        return {"code": 200, "data": data, "total_count": len(data)}
    except Exception as e:
        app_logger.error(f"Error listing xstore templates: {str(e)}")
        return {"code": 301, "msg": get_message("read_xstore_template_error", lang, error=str(e))}


@router.get("/configuration_attributes")
async def get_xstore_template(
        configuration_class: str = Query(..., description="模板 configuration_class"),
        org_id: str = Query(None, description="组织ID"),
        lang: str = Query("en", description="语言: en/zh/zh_tw/jp")
        # user_id=Depends(get_current_user)
):
    """返回展开合并后的模板:每个属性带完整 widget/options 定义,可直接渲染"""
    try:
        data = xconfig_service.resolve_template(configuration_class, org_id, lang)
        if data is None:
            return {"code": 301, "msg": get_message(
                "xstore_template_not_found", lang, configuration_class=configuration_class)}
        return {"code": 200, "data": data}
    except Exception as e:
        app_logger.error(f"Error reading xstore template: {str(e)}")
        return {"code": 301, "msg": get_message("read_xstore_template_error", lang, error=str(e))}


@router.post("/submit")
async def submit_xstore_configuration(
        payload: XstoreConfigurationSubmit,
        org_id: str = Query(..., description="组织ID"),
        lang: str = Query("en", description="语言: en/zh/zh_tw/jp"),
        session=Depends(get_db),
        user_id=Depends(get_current_user)
):
    """新增/修改配置:依 org_id + configuration_class 整组覆盖保存属性值与门店分群"""
    try:
        attributes = [a.model_dump() for a in payload.attributes] if payload.attributes else []
        segments = [s.model_dump() for s in payload.segments] if payload.segments else []
        data = await xconfig_service.submit_configuration(
            session, org_id, payload.configuration_class, attributes, segments, user_id=user_id)
        return {"code": 200, "data": data, "msg": get_message("xstore_config_submitted", lang)}
    except Exception as e:
        app_logger.error(f"Error submitting xstore configuration: {str(e)}")
        return {"code": 301, "msg": get_message("submit_xstore_config_error", lang, error=str(e))}


@router.get("/load")
async def list_xstore_configurations(
        org_id: str = Query(..., description="组织ID"),
        configuration_class: str = Query(None, description="可选,只返回指定模板"),
        lang: str = Query("en", description="语言: en/zh/zh_tw/jp"),
        session=Depends(get_db),
        user_id=Depends(get_current_user)
):
    """查询某 org 下所有已保存配置: [{configuration_class, attributes[], segments[]}]"""
    try:
        data = await xconfig_service.get_configurations_by_org(session, org_id, configuration_class)
        return {"code": 200, "data": data, "total_count": len(data)}
    except Exception as e:
        app_logger.error(f"Error listing xstore configurations: {str(e)}")
        return {"code": 301, "msg": get_message("read_xstore_config_error", lang, error=str(e))}

@router.get("/dispatch")
async def dispatch_xstore_configuration(
        configuration_class: str = Query(..., description="配置模板 configuration_class"),
        org_id: str = Query(..., description="组织ID"),
        lang: str = Query("en", description="语言: en/zh/zh_tw/jp"),
        session=Depends(get_db),
        user_id=Depends(get_current_user)
):
    """下发 xconfiguration 到 worker_task(仅 work 模式;门店取 include=1 的门店分群)"""
    try:
        result = await xconfig_service.dispatch_configuration(
            session, org_id, configuration_class, user_id=user_id)
        if not result.get("dispatched"):
            return {"code": 300, "data": result, "msg": get_message("no_store_data_export", lang)}
        return {"code": 200, "data": result, "msg": get_message("export_tag_success", lang)}
    except Exception as e:
        app_logger.error(f"Error dispatching xstore configuration: {str(e)}")
        return {"code": 301, "msg": get_message("dispatch_xstore_config_error", lang, error=str(e))}


@router.get("/dispatch_status")
async def list_xstore_dispatch_status(
        configuration_class: str = Query(..., description="配置模板 configuration_class"),
        org_id: str = Query(None, description="组织ID"),
        key_word: str = Query(None, description="模糊查询关键字(门店ID/名称)"),
        page: int = Query(1, description="页码"),
        page_size: int = Query(10, description="每页记录数"),
        lang: str = Query("en", description="语言: en/zh/zh_tw/jp"),
        session=Depends(get_db),
        user_id=Depends(get_current_user)
):
    """查询 xconfiguration 下发到 worker_task 的状态列表(默认展示最近一次下发批次)"""
    try:
        result = await xconfig_service.get_dispatch_status_list(
            session, configuration_class, org_id, key_word, page, page_size, lang)
        return {"code": 200, "data": result}
    except Exception as e:
        app_logger.error(f"Error reading xstore dispatch status: {str(e)}")
        return {"code": 301, "msg": get_message("read_xstore_config_error", lang, error=str(e))}