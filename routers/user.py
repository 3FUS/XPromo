from fastapi import APIRouter, HTTPException, Query, Body
from schemas.schemas import SysUserSubmit, SysRoleSubmit
from service import get_db
from core.security import get_current_user

from utils.translator import get_message
from utils.app_config import app_config
from utils.logger import app_logger
router = APIRouter()

from fastapi import Depends

from service.access_service import create_sys_user, create_sys_role, fetch_user_list, fetch_role_list, update_sys_user, \
    update_sys_role, get_user_by_code, get_role_by_code, create_sys_user_role, get_role_by_user_code, \
    update_role_status, update_user_status, get_permissions_with_role, batch_update_role_permissions, \
    get_permissions_with_user, delete_user_by_code, delete_role_by_code, get_org_hierarchy, \
    batch_update_role_org_permissions, get_max_permission_nodes, change_user_password, \
    get_user_organizations, reset_user_password


@router.get("/user/user_list", tags=["user"], description='获取用户列表')
async def get_user_list(key_word: str = None, system_code: str = 'XPRMO',page: int = 1, page_size: int = 20,
                        session=Depends(get_db), user_id=Depends(get_current_user)):
    try:
        return {"code": 200, "msg": "get user list successfully",
                "data": await fetch_user_list(session, key_word,system_code, page, page_size)}
    except Exception as e:
        return {"code": 301, "msg": f"获取用户列表失败{repr(e)}"}


@router.get("/user/role_list", tags=["user"], description='获取角色列表')
async def get_role_list(key_word: str = None, system_code: str = 'XPRMO', page: int = 1, page_size: int = 20,
                        session=Depends(get_db), user_id=Depends(get_current_user)):
    try:
        return {"code": 200, "msg": "获取角色列表成功", "data": await fetch_role_list(session, key_word,system_code, page, page_size)}
    except Exception as e:
        return {"code": 301, "msg": "获取角色列表失败"}


@router.post("/user/user_submit", tags=["user"], description='用户')
async def submit_user(user: SysUserSubmit, session=Depends(get_db), lang: str = Query("en"),
                      user_id=Depends(get_current_user)):
    try:
        if user.user_code:
            if await get_user_by_code(session, user.user_code):
                if user.submit_type == "edit":
                    await update_sys_user(session, user.user_code, user)
                    msg = "update successfully"
                else:
                    return {"code": 301, "msg": get_message("user_code_exist", lang)}
            else:
                if user.user_password is None or user.user_password == "":
                    return {"code": 301, "msg": get_message("user_password_empty", lang)}
                await create_sys_user(session, user)
                msg = "create successfully"
            if user.role_code:
                await create_sys_user_role(session, user.role_code, user.user_code,user.system_code)
        return {"code": 200, "msg": msg}
    except Exception as e:
        return {"code": 301, "msg": f"submit error {repr(e)}"}


@router.post("/user/change_password", tags=["user"], description='修改用户密码')
async def change_password(
        user_code: str,
        old_password: str,
        new_password: str,
        session=Depends(get_db), lang: str = Query("en"), user_id=Depends(get_current_user)
):
    try:
        await change_user_password(session, user_code, old_password, new_password)
        return {"code": 200, "msg": "密码修改成功"}
    except ValueError as e:
        return {"code": 301, "msg": str(e)}
    except Exception as e:
        return {"code": 301, "msg": f"密码修改失败: {repr(e)}"}

@router.post("/user/reset_password", tags=["user"], description='重置用户密码为 6 位随机密码')
async def reset_password(
        user_code: str = Body(..., embed=True),
        session=Depends(get_db), lang: str = Query("en"), user_id=Depends(get_current_user)
):
    try:
        plain_password = await reset_user_password(session, user_code)
        return {"code": 200, "msg": "密码重置成功", "data": {"password": plain_password}}
    except ValueError as e:
        return {"code": 301, "msg": str(e)}
    except Exception as e:
        return {"code": 301, "msg": f"密码重置失败：{repr(e)}"}

@router.post("/user/role_submit", tags=["user"], description='角色')
async def submit_role(role: SysRoleSubmit, session=Depends(get_db), user_id=Depends(get_current_user)):
    try:
        if role.role_code:
            if await get_role_by_code(session, role.role_code, role.system_code):
                if role.submit_type == "edit":
                    await update_sys_role(session, role.role_code, role, role.system_code)
                else:
                    return {"code": 301, "msg": "角色已存在"}
            else:
                await create_sys_role(session, role)
            if role.data:
                app_logger.info(f"role.data: {role.data}")
                await batch_update_role_permissions(session, role.role_code, role.data, role.system_code)
            if role.org_data or role.role_type=="store":
                await batch_update_role_org_permissions(session, role.role_code, role.org_data,role.role_type)

            msg = "create successfully"
        return {"code": 200, "msg": msg}
    except Exception as e:
        return {"code": 301, "msg": f"submit error {repr(e)}"}


@router.delete("/user/delete_user", tags=["user"], description='删除用户')
async def delete_user(user_code: str, session=Depends(get_db), user_id=Depends(get_current_user)):
    try:
        await delete_user_by_code(session, user_code)
        return {"code": 200, "msg": "delete successfully"}
    except Exception as e:
        return {"code": 301, "msg": f"delete error {repr(e)}"}


@router.delete("/user/delete_role", tags=["user"], description='删除角色')
async def delete_role(role_code: str, system_code: str='XPRMO', session=Depends(get_db), user_id=Depends(get_current_user)):
    try:
        await delete_role_by_code(session, role_code,system_code)
        return {"code": 200, "msg": "delete successfully"}
    except Exception as e:
        return {"code": 301, "msg": f"delete error {repr(e)}"}


@router.get("/user/role_by_user_code", tags=["user"], description='获取用户的角色')
async def role_by_user_code(user_code: str,system_code: str='XPRMO', session=Depends(get_db), user_id=Depends(get_current_user)):
    try:
        data = await get_role_by_user_code(session, user_code,system_code)

        return {"code": 200, "msg": "get role by user code successfully", "data": data}
    except Exception as e:
        return {"code": 301, "msg": f"get role by user code error {repr(e)}"}


@router.post("/user/update_user_status", tags=["user"], description='更新状态')
async def set_user_status(
        user_code: str,
        user_status: str,
        session=Depends(get_db), user_id=Depends(get_current_user)
):
    try:
        await update_user_status(session, user_code, user_status)
        return {'code': 200, "message": "user status updated successfully."}
    except Exception as e:
        return {'code': 301, "message": str(e)}


@router.post("/user/update_role_status", tags=["user"], description='更新状态')
async def set_role_status(
        role_code: str,
        role_status: str,
        session=Depends(get_db), user_id=Depends(get_current_user)
):
    try:
        await update_role_status(session, role_code, role_status)
        return {'code': 200, "message": "role status updated successfully."}
    except Exception as e:
        return {'code': 301, "message": str(e)}


@router.get("/user/role_permissions/", tags=["user"])
async def get_role_hierarchical_permissions(role_code: str = '', system_code: str = 'XPRMO', session=Depends(get_db),
                                            user_id=Depends(get_current_user)):
    try:
        return await get_permissions_with_role(session, role_code,system_code)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.get("/user/user_permissions/", tags=["user"])
async def get_user_hierarchical_permissions(user_code: str,system_code: str = 'XPRMO', session=Depends(get_db),
                                            org_id: str = Query(None, description="ORG ID"),
                                            lang: str = Query("en"),
                                            user_id=Depends(get_current_user)):
    try:
        result_menus = await get_permissions_with_user(session, user_code,system_code)
        if result_menus is None:
            return {"code": 301, "msg": get_message("user_no_permission", lang)}
        result_org = await get_max_permission_nodes(session, user_code, system_code,org_id)
        return {
            "code": 200,
            "user_code": user_code,
            "data": result_menus,
            "org_data": result_org

        }
        # return await get_permissions_with_user(session, user_code)
    except ValueError as e:
        return {"code": 301, "msg": str(e)}


@router.get("/user/org_hierarchy/", tags=["user"])
async def get_org_hierarchy_tree(org_id: str = Query(None, description="ORG ID"), session=Depends(get_db),
                                 user_id=Depends(get_current_user)):
    try:
        return await get_org_hierarchy(session, org_id)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.get("/user/org_id_by_current_user", tags=["user"])
async def get_org_id_by_user(
        lang: str = Query("en", description="语言: 'en' 英文, 'zh' 简体中文"),
        system_code: str = Query("XPRMO", description="系统代码"),
        session=Depends(get_db),
        user_id=Depends(get_current_user)):
    try:
        org_config = app_config.org_config

        # 获取用户组织信息
        user_orgs = await get_user_organizations(session, user_id, org_config,system_code)

        # 根据语言偏好处理返回数据
        processed_orgs = []
        for org in user_orgs:
            processed_org = org.copy()

            # 根据语言设置返回相应的名称
            if lang == "zh":
                if 'org_name_zh' in processed_org and processed_org['org_name_zh']:
                    processed_org['org_name'] = processed_org['org_name_zh']
            # 可以添加更多语言支持

            # 移除语言特定字段，避免暴露给前端多余数据
            processed_org.pop('org_name_zh', None)

            processed_orgs.append(processed_org)

        return {
            'code': 200,
            'data': processed_orgs,
            'total_count': len(processed_orgs)
        }

    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
